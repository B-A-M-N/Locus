"""Fail closed for dashboard writes unless releases are verified and aligned."""
from __future__ import annotations


def release_alignment(dashboard_manifest: dict, gateway_status: dict) -> str:
    """Return aligned, mismatch, or unknown from verified artifact evidence."""
    dashboard_manifest = (dashboard_manifest
                          if isinstance(dashboard_manifest, dict) else {})
    gateway_status = gateway_status if isinstance(gateway_status, dict) else {}
    deployment = gateway_status.get("deployment")
    deployment = deployment if isinstance(deployment, dict) else {}
    if deployment.get("artifact_state") != "verified":
        return "unknown"
    for field in ("release_id", "artifact_identity"):
        dashboard_value = dashboard_manifest.get(field)
        gateway_value = deployment.get(field)
        if (not isinstance(dashboard_value, str) or not dashboard_value
                or dashboard_value == "unknown"
                or not isinstance(gateway_value, str) or not gateway_value
                or gateway_value == "unknown"):
            return "unknown"
        if dashboard_value != gateway_value:
            return "mismatch"
    return "aligned"


__all__ = ["release_alignment"]
