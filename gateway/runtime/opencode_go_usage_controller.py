"""Status-key protected operator controller for OpenCode Go usage."""
from __future__ import annotations

from typing import Any
from urllib.parse import parse_qs, urlsplit

from gateway.providers.opencode_go_usage import (
    OpenCodeUsageUnavailable,
    fetch_opencode_go_usage,
)


def handle_opencode_go_usage(handler: Any) -> None:
    """Return one active managed Go account's usage, without secret material."""
    if not handler._authorize_control_endpoint():
        handler._send_client_error(
            401, "gateway_authentication_required",
            "A valid status credential is required.",
        )
        return

    application = getattr(getattr(handler, "server", None), "application", None)
    runtime = getattr(application, "runtime", None) or getattr(handler, "runtime", None)
    generation = getattr(runtime, "generation", None)
    if generation is None:
        generation = getattr(handler, "generation", None)
    manager = getattr(generation, "credential_manager", None)
    from gateway.router.adapter_selection import select_adapter_for_target
    adapter = select_adapter_for_target(
        generation, "opencode_go", "opencode_go")
    if manager is None or adapter is None:
        handler._send_control_json(503, {
            "available": False,
            "error": {"code": "opencode_go_not_configured"},
        })
        return

    try:
        credential_rows = manager.status().get("credentials", ())
        accounts = sorted({
            str(row.get("account", ""))
            for row in credential_rows
            if row.get("provider") == "opencode_go"
            and row.get("status") == "active"
            and not row.get("expired_now")
            and row.get("account")
        })
    except Exception:
        handler._send_control_json(503, {
            "available": False,
            "error": {"code": "credential_status_unavailable"},
        })
        return

    query = parse_qs(urlsplit(handler.path).query, keep_blank_values=True)
    requested = query.get("account", [])
    if len(requested) > 1 or (requested and len(requested[0]) > 128):
        handler._send_control_json(400, {
            "available": False,
            "error": {"code": "invalid_account_selector"},
        })
        return
    account = requested[0] if requested else (accounts[0] if len(accounts) == 1 else "")
    if not account:
        code = "go_credential_unavailable" if not accounts else "account_required"
        handler._send_control_json(503 if not accounts else 409, {
            "available": False,
            "accounts": accounts,
            "error": {"code": code},
        })
        return
    if account not in accounts:
        handler._send_control_json(404, {
            "available": False,
            "error": {"code": "go_account_unavailable"},
        })
        return

    try:
        payload = fetch_opencode_go_usage(
            adapter=adapter, manager=manager, account=account)
    except OpenCodeUsageUnavailable as exc:
        status = 503 if exc.code == "go_credential_unavailable" else 502
        handler._send_control_json(status, {
            "available": False,
            "provider": "opencode_go",
            "account": account,
            "error": {"code": exc.code},
        })
        return
    handler._send_control_json(200, {"available": True, **payload})
