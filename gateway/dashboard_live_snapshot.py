"""Compose one authenticated gateway and indexed-telemetry snapshot."""
from __future__ import annotations

import time
from typing import Any, Callable

from gateway.dashboard_batch_projection import project_batch_live_status
from gateway.dashboard_credential_controller import DashboardCredentialController


class DashboardLiveSnapshotBuilder:
    """Build a live dashboard snapshot without owning publisher lifecycle."""

    def __init__(self, *, gateway_client: Any, telemetry_source: Any,
                 batch_projector: Callable[..., Any] = project_batch_live_status,
                 attach_credentials: Callable[..., Any] =
                 DashboardCredentialController.attach_to_provider_rows) -> None:
        self._gateway = gateway_client
        self._telemetry_source = telemetry_source
        self._project_batches = batch_projector
        self._attach_credentials = attach_credentials

    def build(self) -> dict[str, Any]:
        """Read bounded gateway projections and compose the current snapshot."""
        status_code, status = self._gateway.get_json(
            "/__locus_gateway_status")
        live_code, live_body = self._gateway.get_text(
            "/__locus_gateway_liveness", timeout=3.0, max_bytes=4096)
        ready_code, readiness = self._gateway.get_json(
            "/__locus_gateway_readiness")
        self._telemetry_source.select(status)
        batches = {"available": False}
        batch_code, batch_payload = self._gateway.get_json(
            "/__locus_gateway_batches?limit=50")
        if batch_code == 200:
            batches = self._project_batches(batch_payload, status)
        telemetry = self._telemetry_source.current
        if telemetry is None:
            return {
                "schema_version": 1, "generated_at": time.time(),
                "dashboard_connected": True,
                "gateway_connected": status_code == 200,
                "telemetry_current": False,
                "error": "telemetry_unavailable", "batches": batches,
            }
        snapshot = telemetry.live_snapshot(
            gateway_status=status, liveness_status=live_code,
            liveness_body=live_body, readiness_status=ready_code,
            readiness=readiness, status_connected=status_code == 200,
            batches=batches)
        credential_code, credential_payload = self._gateway.get_json(
            "/__locus_gateway_credentials")
        if credential_code == 200:
            self._attach_credentials(
                snapshot.get("live_capacity", {}).get("providers"),
                credential_payload)
        return snapshot
