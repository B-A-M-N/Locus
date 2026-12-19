"""Dashboard HTTP proxy operations for managed provider credentials."""
from __future__ import annotations

from dataclasses import dataclass
import json
import re
from typing import Any, Callable


@dataclass(frozen=True)
class DashboardCredentialResponse:
    status: int
    body: bytes
    content_type: str = "application/json; charset=utf-8"


class DashboardCredentialController:
    """Validate and proxy credential operations after dashboard auth gates.

    The gateway credential manager remains the credential and reconciliation
    state owner. This controller owns only dashboard request validation,
    gateway-path mapping, schema projection, and audit outcome mapping.
    """

    def __init__(self, *, proxy: Callable[..., Any], audit: Callable[..., None],
                 actor: str) -> None:
        self._proxy = proxy
        self._audit = audit
        self._actor = actor

    def get(self) -> tuple[int, bytes]:
        status, body = self._proxy(
            "GET", "/__locus_gateway_credentials")
        if status in (200, 503):
            try:
                payload = json.loads(body)
                payload["schema_version"] = 1
                body = json.dumps(payload, separators=(",", ":")).encode()
            except (TypeError, ValueError):
                pass
        return status, body

    @staticmethod
    def attach_to_provider_rows(provider_rows: Any,
                                credential_payload: Any) -> None:
        """Join only safe managed-key metadata to matching provider rows."""
        credentials = (credential_payload.get("credentials")
                       if isinstance(credential_payload, dict) else None)
        if not isinstance(credentials, list):
            return
        grouped = {}
        for credential in credentials[:512]:
            if not isinstance(credential, dict):
                continue
            provider = credential.get("provider")
            account = credential.get("account")
            if not isinstance(provider, str) or not isinstance(account, str):
                continue
            fingerprint = credential.get("fingerprint")
            version = credential.get("version")
            status = credential.get("status")
            inflight = credential.get("inflight")
            safe = {
                "fingerprint": (fingerprint.lower()
                                if isinstance(fingerprint, str) and
                                re.fullmatch(
                                    r"[0-9a-f]{12,64}", fingerprint.lower())
                                else None),
                "version": version if isinstance(version, (str, int)) else None,
                "status": status if status in {
                    "active", "staged", "retired", "revoked", "pending",
                    "rotation_pending", "unknown"} else "unknown",
                "in_flight": (inflight if isinstance(inflight, int) and
                              not isinstance(inflight, bool) and inflight >= 0
                              else None),
            }
            grouped.setdefault((provider[:96], account[:96]), []).append(safe)
        if not isinstance(provider_rows, list):
            return
        for row in provider_rows:
            if not isinstance(row, dict):
                continue
            identity = (row.get("provider"), row.get("account"))
            row["managed_credentials"] = list(grouped.get(identity, ()))

    def reconcile(self, data: dict[str, Any]) -> DashboardCredentialResponse:
        if (set(data) != {"operation_id", "outcome"}
                or not isinstance(data.get("operation_id"), str)
                or not isinstance(data.get("outcome"), str)
                or data.get("outcome") not in {"verified", "failed"}):
            raise ValueError("invalid provider revocation reconciliation")

        status, body = self._proxy(
            "POST", "/__locus_gateway_credentials/reconcile",
            json.dumps(data, separators=(",", ":")).encode())
        self._audit(
            "credential_revocation_reconciliation", actor=self._actor,
            outcome="success" if status < 400 else "failure",
            target=data["operation_id"][:96])
        return DashboardCredentialResponse(status, body)


__all__ = ["DashboardCredentialController", "DashboardCredentialResponse"]
