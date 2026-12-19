"""Read and project OpenCode Go account usage through its managed credential.

This is an operator metadata request, not inference and not per-request
accounting. It owns only the fixed Go usage endpoint and its small response
schema; credential selection remains with ``CredentialManager``.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from gateway.providers.base import ProviderCredential, ProviderRequest, ProviderTarget

USAGE_URL = "https://opencode.ai/inference/go/v1/usage"
MAX_USAGE_BYTES = 16 * 1024
USAGE_TIMEOUT_SECONDS = 4.0
LOCUS_USER_AGENT = "Locus/1.0.0"


class OpenCodeUsageUnavailable(Exception):
    """A safe, content-free reason the account snapshot is unavailable."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _project_usage(body: bytes) -> dict[str, dict[str, Any]]:
    try:
        payload = json.loads(body.decode("utf-8", errors="strict"))
    except (UnicodeDecodeError, ValueError, TypeError):
        raise OpenCodeUsageUnavailable("invalid_usage_response") from None
    if not isinstance(payload, dict) or not isinstance(payload.get("usage"), dict):
        raise OpenCodeUsageUnavailable("invalid_usage_response")

    result = {}
    for meter in ("rolling", "weekly", "monthly"):
        row = payload["usage"].get(meter)
        if not isinstance(row, dict):
            raise OpenCodeUsageUnavailable("invalid_usage_response")
        status = row.get("status")
        percent = row.get("percent")
        resets_at = row.get("resetsAt")
        if (not isinstance(status, str)
                or status not in {"ok", "rate-limited"}
                or isinstance(percent, bool)
                or not isinstance(percent, int)
                or not 0 <= percent <= 100
                or not isinstance(resets_at, str)
                or len(resets_at) > 40):
            raise OpenCodeUsageUnavailable("invalid_usage_response")
        try:
            datetime.fromisoformat(resets_at.replace("Z", "+00:00"))
        except ValueError:
            raise OpenCodeUsageUnavailable("invalid_usage_response") from None
        result[meter] = {
            "status": status,
            "percent": percent,
            "resets_at": resets_at,
        }
    return result


def fetch_opencode_go_usage(*, adapter: Any, manager: Any, account: str) -> dict:
    """Fetch one exact managed Go account's bounded usage snapshot.

    The URL and provider identity are fixed here. The caller cannot select a
    host, supply credentials, or cause Zen/application credentials to be
    considered. The lease spans the full request and is always released.
    """
    lease = None
    try:
        lease = manager.lease_for_target("opencode_go", account)
        if lease is None:
            raise OpenCodeUsageUnavailable("go_credential_unavailable")
        record = lease.record
        secret = lease.secret().reveal()
        credential = ProviderCredential(
            secret=secret, provider="opencode_go", account=account,
            managed_route=True,
        )
        target = ProviderTarget(
            base_url="https://opencode.ai/inference/go",
            provider="opencode_go", account=account,
        )
        headers = adapter._headers(target, credential, body=b"", client_headers={})
        headers["User-Agent"] = LOCUS_USER_AGENT
        request = ProviderRequest(
            "GET", USAGE_URL, headers, b"",
            connection_scope=("opencode_go", account, record.credential_id),
        )
        execution = adapter.send(request, timeout=USAGE_TIMEOUT_SECONDS)
        response = getattr(execution, "response", None)
        if response is None:
            raise OpenCodeUsageUnavailable("upstream_unavailable")
        stream = getattr(response, "stream", None)
        try:
            length = (response.headers or {}).get("content-length", "")
            if length:
                try:
                    if int(length) > MAX_USAGE_BYTES:
                        raise OpenCodeUsageUnavailable("usage_response_too_large")
                except ValueError:
                    pass
            body = response.body
            if stream is not None:
                body = stream.read(MAX_USAGE_BYTES + 1)
            if len(body) > MAX_USAGE_BYTES:
                raise OpenCodeUsageUnavailable("usage_response_too_large")
        finally:
            close = getattr(stream, "close", None)
            if callable(close):
                close()
        if response.status != 200:
            # Do not relay provider errors, raw bodies, or headers.
            code = "go_entitlement_unavailable" if response.status == 403 else "upstream_unavailable"
            raise OpenCodeUsageUnavailable(code)
        return {
            "provider": "opencode_go",
            "account": account,
            "usage": _project_usage(body),
            "fetched_at": datetime.now(timezone.utc).isoformat(),
        }
    except OpenCodeUsageUnavailable:
        raise
    except Exception:
        # Transport and provider exceptions can contain URLs, response data,
        # or authorization details. The dashboard receives only a typed code.
        raise OpenCodeUsageUnavailable("upstream_unavailable") from None
    finally:
        if lease is not None:
            lease.release()
