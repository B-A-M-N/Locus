"""Final serving-readiness composition over already-owned health facts."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Dict, Tuple

from gateway.runtime.publication_results import publication_status_projection


def compose_serving_readiness(health_service: Any,
                              admission_controllers: Any,
                              runtime: Any) -> Tuple[Dict[str, Any], int]:
    """Gather canonical runtime facts and apply the serving gate.

    Health, credential persistence, publication, and capacity-authority
    modules own their observations. This controller coordinates those facts;
    an HTTP handler supplies the active services/runtime and frames the result.
    """
    from gateway.observability.health import (
        credential_health_readiness,
        go_authority_readiness,
        operational_health_snapshot,
    )
    from gateway.runtime.capacity_authority import (
        configured_default_mode,
        go_authority_recovery_report,
        go_authority_snapshot,
    )

    snapshot = operational_health_snapshot(
        health_service, admission_controllers or {})
    publication_failure = tuple(
        getattr(runtime, "publication_failure", ()) or ())
    publication_effects = tuple(
        getattr(runtime, "publication_effects", ()) or ())
    go_section = go_authority_readiness(
        runtime,
        capacity_mode_fn=configured_default_mode,
        authority_snapshot_fn=go_authority_snapshot,
        authority_recovery_fn=go_authority_recovery_report,
    )
    return project_serving_readiness(
        snapshot["readiness"],
        credential_health=credential_health_readiness(),
        runtime_generation=getattr(
            getattr(runtime, "generation", None), "generation", 0),
        publication_failure=publication_failure,
        publication_effects=publication_effects,
        go_authority=go_section,
        provider_views_configured=health_service is not None,
    )


def project_serving_readiness(
        readiness: Mapping[str, Any], *,
        credential_health: Mapping[str, Any],
        runtime_generation: int,
        publication_failure: Sequence[Any],
        publication_effects: Sequence[Any] = (),
        go_authority: Mapping[str, Any],
        provider_views_configured: bool) -> Tuple[Dict[str, Any], int]:
    """Return the readiness payload and HTTP status from owned snapshots.

    Provider/admission, credential, publication, and Go-authority facts are
    gathered by their existing owners. This function composes their serving
    gates; callers retain HTTP serialization and response framing.
    """
    payload = dict(readiness)
    reasons = payload.get("degraded_reasons")
    if isinstance(reasons, list):
        payload["degraded_reasons"] = list(reasons)
    credential_section = credential_health["section"]
    credential_blocks = bool(credential_health.get("blocks_ready"))
    payload["credential_health_persistence"] = credential_section
    if credential_blocks:
        payload["ready"] = False
        payload["status"] = "unready"
        payload.setdefault("degraded_reasons", []).append(
            "credential_health_persistence_degraded")

    publication = publication_status_projection(
        runtime_generation, tuple(publication_failure or ()),
        tuple(publication_effects or ()))
    failed_effects = tuple(publication["failed_effects"])
    payload["runtime_publication"] = publication
    if failed_effects:
        payload["ready"] = False
        payload["status"] = "unready"
        payload.setdefault("degraded_reasons", []).append(
            "runtime_publication_incomplete")

    go_section = dict(go_authority)
    payload["go_authority"] = go_section
    go_blocking = bool(go_section.get("blocking"))
    if go_blocking:
        payload["ready"] = False
        payload["status"] = "unready"
        payload.setdefault("degraded_reasons", []).extend(
            [str(reason) for reason in go_section.get("reasons", []) or []])

    admission_state = (payload.get("admission") or {}).get("state")
    admission_ready = admission_state == "ready"
    go_mode = go_section.get("mode")
    authority_ready = (
        not go_blocking
        and (go_mode != "go" or go_section.get("available") is True)
    )
    genuine_gates_clean = (
        admission_ready
        and not bool(failed_effects)
        and not credential_blocks
        and not go_blocking
    )
    if payload.get("ready"):
        status_code = 200
        provider_readiness = "ready"
    elif provider_views_configured:
        status_code = 503
        provider_readiness = "unready"
    elif genuine_gates_clean:
        status_code = 200
        provider_readiness = "unknown"
        payload.setdefault("degraded_reasons", []).append(
            "provider_readiness_not_configured")
    else:
        status_code = 503
        provider_readiness = "unknown"

    # Additive explicit structural-vs-provider readiness fields (LOC-R19-11);
    # preserves existing top-level `ready` / `status` compatibility semantics.
    payload["serving_ready"] = bool(genuine_gates_clean)
    payload["admission_ready"] = bool(admission_ready)
    payload["authority_ready"] = bool(authority_ready)
    payload["provider_readiness"] = provider_readiness
    payload["provider_health_configured"] = bool(provider_views_configured)
    return payload, status_code
