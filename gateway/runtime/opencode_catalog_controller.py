"""Status-key protected operator controller for OpenCode model catalogs."""
from __future__ import annotations

import json
from typing import Any
from urllib.parse import parse_qs, urlsplit

from gateway.config import build_config_from_file
from gateway.config_document import (
    ConfigDocumentConflict,
    ConfigDocumentError,
    config_document_digest,
    prepare_model_document_update,
)

from gateway.providers.opencode_catalog import (
    OpenCodeCatalogUnavailable,
    fetch_opencode_catalog,
)

_PROVIDERS = frozenset({"opencode_go", "opencode_zen"})


def handle_opencode_catalog(handler: Any, *, sync: bool = False) -> None:
    """Read or explicitly synchronize one active managed account catalog."""
    if not handler._authorize_control_endpoint():
        handler._send_client_error(
            401, "gateway_authentication_required",
            "A valid status credential is required.",
        )
        return
    application = getattr(getattr(handler, "server", None), "application", None)
    runtime = (getattr(application, "runtime", None) if application is not None
               else getattr(handler, "runtime", None))
    generation = getattr(runtime, "generation", None)
    if generation is None and application is None:
        generation = getattr(handler, "generation", None)
    if generation is None:
        handler._send_control_json(503, {
            "available": False,
            "error": {"code": "serving_runtime_unavailable"},
        })
        return
    manager = getattr(generation, "credential_manager", None)
    from gateway.router.adapter_selection import select_adapter_for_target
    query = parse_qs(urlsplit(handler.path).query, keep_blank_values=True)
    provider_values = query.get("provider", [])
    account_values = query.get("account", [])
    if (set(query) != {"provider", "account"}
            or len(provider_values) != 1 or len(account_values) != 1
            or provider_values[0] not in _PROVIDERS
            or not account_values[0] or len(account_values[0]) > 128):
        handler._send_control_json(400, {
            "available": False,
            "error": {"code": "invalid_catalog_selector"},
        })
        return
    provider, account = provider_values[0], account_values[0]
    sync_request = None
    if sync:
        sync_request = _parse_sync_request(handler, provider, account)
        if sync_request is None:
            return
        if generation.generation != sync_request["config_generation"]:
            handler._send_control_json(409, {
                "error": {"code": "stale_config_generation"},
            })
            return
        source = getattr(runtime, "startup_source", None)
        if (getattr(runtime, "manager", None) is None
                or not isinstance(source, dict)
                or source.get("kind") != "toml" or not source.get("path")):
            handler._send_control_json(409, {
                "error": {"code": "persistent_toml_source_required"},
            })
            return
        try:
            current_digest = config_document_digest(source["path"])
        except ConfigDocumentError:
            handler._send_control_json(409, {
                "error": {"code": "persistent_toml_source_unavailable"},
            })
            return
        if current_digest != sync_request["config_source_digest"]:
            handler._send_control_json(409, {
                "error": {"code": "stale_config_source"},
            })
            return
    adapter = select_adapter_for_target(
        generation, provider, provider)
    if manager is None or adapter is None:
        handler._send_control_json(503, {
            "available": False,
            "error": {"code": "opencode_provider_not_configured"},
        })
        return
    try:
        credentials = manager.status().get("credentials", ())
        active = any(
            row.get("provider") == provider and row.get("account") == account
            and row.get("status") == "active" and not row.get("expired_now")
            for row in credentials if isinstance(row, dict)
        )
    except Exception:
        handler._send_control_json(503, {
            "available": False,
            "error": {"code": "credential_status_unavailable"},
        })
        return
    if not active:
        handler._send_control_json(404, {
            "available": False,
            "error": {"code": "managed_account_unavailable"},
        })
        return
    try:
        payload = fetch_opencode_catalog(
            adapter=adapter, manager=manager, provider=provider, account=account)
    except OpenCodeCatalogUnavailable as exc:
        status = 404 if exc.code == "credential_unavailable" else 502
        handler._send_control_json(status, {
            "available": False, "provider": provider, "account": account,
            "error": {"code": exc.code},
        })
        return
    if sync:
        _sync_selected_models(
            handler, runtime, provider, account, payload, sync_request)
        return
    startup_source = getattr(runtime, "startup_source", None)
    registration_available = bool(
        isinstance(startup_source, dict)
        and startup_source.get("kind") == "toml"
        and startup_source.get("path")
        and generation is not None
        and getattr(runtime, "manager", None) is not None)
    source_digest = None
    if registration_available:
        try:
            source_digest = config_document_digest(startup_source["path"])
        except ConfigDocumentError:
            registration_available = False
    payload.update({
        "config_generation": getattr(generation, "generation", None),
        "config_source_digest": source_digest,
        "registration_available": registration_available,
    })
    handler._send_control_json(200, {"available": True, **payload})


def _parse_sync_request(handler: Any, provider: str,
                        account: str) -> dict[str, Any] | None:
    """Validate a bounded operator request before any upstream catalog read."""
    from gateway.runtime.http_control import (
        ControlBodyError, read_control_body,
    )

    try:
        raw = read_control_body(handler, max_bytes=32 * 1024)
        def unique_pairs(pairs):
            value = {}
            for key, item in pairs:
                if key in value:
                    raise ValueError("duplicate JSON property")
                value[key] = item
            return value
        request = json.loads(raw.decode("utf-8"),
                             object_pairs_hook=unique_pairs)
    except ControlBodyError as exc:
        handler._send_control_json(exc.status, {
            "error": {"code": exc.code, "message": str(exc)},
        })
        return None
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError):
        handler._send_control_json(400, {
            "error": {"code": "invalid_catalog_sync_request"},
        })
        return None
    if not isinstance(request, dict):
        handler._send_control_json(400, {
            "error": {"code": "invalid_catalog_sync_request"},
        })
        return None
    allowed = {"provider", "account", "selected_model_ids",
               "config_generation", "config_source_digest"}
    selected = request.get("selected_model_ids")
    expected_generation = request.get("config_generation")
    expected_digest = request.get("config_source_digest")
    if (set(request) != allowed or request.get("provider") != provider
            or request.get("account") != account
            or not isinstance(selected, list) or not selected
            or len(selected) > 256
            or any(not isinstance(item, str) or not item for item in selected)
            or len(set(selected)) != len(selected)
            or not isinstance(expected_generation, int)
            or isinstance(expected_generation, bool)
            or not isinstance(expected_digest, str)
            or len(expected_digest) != 64):
        handler._send_control_json(400, {
            "error": {"code": "invalid_catalog_sync_request"},
        })
        return None
    return request


def _sync_selected_models(handler: Any, runtime: Any, provider: str,
                          account: str, catalog: dict[str, Any],
                          request: dict[str, Any]) -> None:
    """Bind only freshly fetched catalog IDs through the config CAS owner."""
    selected = request["selected_model_ids"]
    expected_generation = request["config_generation"]
    expected_digest = request["config_source_digest"]
    manager = getattr(runtime, "manager", None)
    startup_source = getattr(runtime, "startup_source", None)
    if (manager is None or not isinstance(startup_source, dict)
            or startup_source.get("kind") != "toml"
            or not startup_source.get("path")):
        handler._send_control_json(409, {
            "error": {"code": "persistent_toml_source_required"},
        })
        return
    by_id = {model.get("id"): model for model in catalog.get("models", [])
             if isinstance(model, dict) and isinstance(model.get("id"), str)}
    if any(model_id not in by_id for model_id in selected):
        handler._send_control_json(409, {
            "error": {"code": "catalog_selection_stale"},
        })
        return
    if any(by_id[model_id].get("locus_supported") is not True
           for model_id in selected):
        handler._send_control_json(400, {
            "error": {"code": "catalog_model_unsupported"},
        })
        return
    path = startup_source["path"]
    try:
        update = prepare_model_document_update(
            path,
            [{"id": model_id, "provider": provider, "account": account,
              "upstream_model_id": model_id} for model_id in selected],
            expected_digest=expected_digest,
        )
    except ConfigDocumentConflict:
        handler._send_control_json(409, {
            "error": {"code": "stale_config_source"},
        })
        return
    except ConfigDocumentError:
        handler._send_control_json(400, {
            "error": {"code": "invalid_model_configuration"},
        })
        return
    with update:
        if not update.added_model_ids:
            handler._send_control_json(200, {
                "available": True,
                "added_model_ids": [],
                "config_generation": runtime.generation.generation,
                "config_source_digest": update.candidate_digest,
                "durability_confirmed": True,
            })
            return
        try:
            candidate = build_config_from_file(str(update.candidate_path))
            prepared = runtime.prepare_generation(
                candidate, source="opencode-model-catalog-sync")
            installed = runtime.install_generation(
                prepared, expected=expected_generation,
                source_commit=update.commit)
        except Exception as exc:
            from gateway.runtime.composition import RuntimePublicationError
            from gateway.config import GenerationConflict
            if isinstance(exc, RuntimePublicationError):
                handler._send_control_json(503, {
                    "error": {
                        "code": "generation_published_dispatch_blocked",
                        "generation": exc.generation,
                    },
                })
                return
            status = 409 if isinstance(exc, (GenerationConflict,
                                              ConfigDocumentConflict)) else 400
            code = ("stale_config_generation" if status == 409
                    else "model_configuration_rejected")
            handler._send_control_json(status, {"error": {"code": code}})
            return
    handler._send_control_json(200, {
        "available": True,
        "added_model_ids": list(update.added_model_ids),
        "config_generation": installed.generation,
        "config_source_digest": update.candidate_digest,
        "durability_confirmed": update.durability_confirmed,
    })
