"""Evidence-backed cooperative-to-authenticated client migration planner (LOC-R25-04, R30-017..019).

Uses explicit 8-state evidence-backed migration stages rather than inferring
cutover readiness solely from config/key presence. Does not require mandatory
financial spending quotas for authentication readiness.
"""
from __future__ import annotations

from enum import Enum
import time
from typing import Any, Iterable, Mapping, Sequence

from gateway.config_routes import resolve_environments


class MigrationState(str, Enum):
    DISCOVERED = "DISCOVERED"
    GRANTS_VALIDATED = "GRANTS_VALIDATED"
    KEY_PROVISIONED = "KEY_PROVISIONED"
    APPLICATION_CONFIGURED = "APPLICATION_CONFIGURED"
    ISOLATED_REQUEST_VERIFIED = "ISOLATED_REQUEST_VERIFIED"
    LIVE_CUTOVER_APPROVED = "LIVE_CUTOVER_APPROVED"
    AUTHENTICATED_TRAFFIC_OBSERVED = "AUTHENTICATED_TRAFFIC_OBSERVED"
    COOPERATIVE_ACCESS_DISABLED = "COOPERATIVE_ACCESS_DISABLED"


MIGRATION_STAGES = (
    ("stage_1_inventory", "Inventory applications and existing access patterns"),
    ("stage_2_provision", "Provision application credentials and explicit permissions"),
    ("stage_3_isolated_validation", "Validate each application against an isolated endpoint"),
    ("stage_4_incremental_migrate", "Migrate individual applications one route/client at a time"),
    ("stage_5_verify_attribution", "Verify identity attribution and shared provider-account capacity"),
    ("stage_6_disable_cooperative", "Disable cooperative access where no longer required"),
)


def _is_key_usable(key: Mapping[str, Any], now_unix: float) -> bool:
    if not isinstance(key, Mapping) or key.get("revoked"):
        return False
    exp = key.get("expires_at")
    if exp is not None:
        try:
            if float(exp) <= now_unix:
                return False
        except (TypeError, ValueError):
            return False
    return True


def build_client_migration_plan(
    config: Any,
    *,
    existing_keys: Sequence[Mapping[str, Any]] = (),
    observed_applications: Iterable[str] = (),
    verified_evidence_by_principal: Mapping[str, Mapping[str, bool]] | None = None,
    now_unix: float | None = None,
) -> dict[str, Any]:
    """Return a read-only, evidence-backed migration plan for authenticated workflows."""
    now = time.time() if now_unix is None else float(now_unix)
    routes = sorted(resolve_environments(config))
    production_envs = list(getattr(config, "production_environments", ()) or ())
    identity_mode = str(getattr(config, "client_identity_mode", "cooperative") or "cooperative")
    key_mode = str(getattr(config, "client_key_mode", "hybrid") or "hybrid")
    permissions = getattr(config, "client_permissions", {}) or {}
    quotas = getattr(config, "client_quotas", {}) or {}
    ev_map = verified_evidence_by_principal or {}

    usable_keys_by_principal: dict[str, list[dict[str, Any]]] = {}
    for key in existing_keys:
        if not _is_key_usable(key, now):
            continue
        pid = str(key.get("principal_id") or key.get("name") or "")
        if pid:
            usable_keys_by_principal.setdefault(pid, []).append(dict(key))

    all_apps = sorted(
        set(permissions.keys())
        | set(quotas.keys())
        | set(usable_keys_by_principal.keys())
        | {str(a).strip() for a in observed_applications if str(a).strip()}
    )

    applications: list[dict[str, Any]] = []
    for app in all_apps:
        grants = sorted(str(g) for g in (permissions.get(app) or ()))
        app_quotas = dict(quotas.get(app) or {})
        keys = usable_keys_by_principal.get(app, [])
        ev = ev_map.get(app) or {}

        has_traffic_grant = "traffic:use" in grants
        has_model_grant = any(g.startswith("model:") for g in grants)
        grants_ok = bool(has_traffic_grant and has_model_grant)
        has_quota = any(
            not isinstance(v, bool) and isinstance(v, (int, float)) and v > 0
            for v in app_quotas.values()
        )
        key_ok = bool(keys)
        app_configured = bool(ev.get("application_configured", False))
        isolated_verified = bool(ev.get("isolated_request_verified", False))
        cutover_approved = bool(ev.get("live_cutover_approved", False))
        auth_observed = bool(ev.get("authenticated_traffic_observed", False))

        # R30-017: Evidence-backed state machine (never infer isolated verification from key existence!).
        if identity_mode == "authenticated" and auth_observed:
            state = MigrationState.COOPERATIVE_ACCESS_DISABLED
        elif auth_observed:
            state = MigrationState.AUTHENTICATED_TRAFFIC_OBSERVED
        elif cutover_approved and isolated_verified:
            state = MigrationState.LIVE_CUTOVER_APPROVED
        elif isolated_verified and key_ok and grants_ok:
            state = MigrationState.ISOLATED_REQUEST_VERIFIED
        elif app_configured and key_ok and grants_ok:
            state = MigrationState.APPLICATION_CONFIGURED
        elif key_ok and grants_ok:
            state = MigrationState.KEY_PROVISIONED
        elif grants_ok:
            state = MigrationState.GRANTS_VALIDATED
        else:
            state = MigrationState.DISCOVERED

        # Ready for authenticated cutover requires grants + usable non-expired key + isolated verification
        # (financial/usage quotas remain optional safeguards, NOT mandatory blockers!).
        ready_for_auth = bool(grants_ok and key_ok and isolated_verified)
        applications.append({
            "principal_id": app,
            "migration_state": state.value,
            "active_key_count": len(keys),
            "has_explicit_grants": grants_ok,
            "has_optional_quota": has_quota,
            "isolated_request_verified": isolated_verified,
            "ready_for_authenticated_cutover": ready_for_auth,
            "missing_prerequisites": [
                req for req, ok in (
                    ("traffic:use_grant", has_traffic_grant),
                    ("model_grant", has_model_grant),
                    ("usable_non_expired_key", key_ok),
                    ("isolated_request_verification", isolated_verified),
                )
                if not ok
            ],
        })

    ready_count = sum(1 for a in applications if a["ready_for_authenticated_cutover"])
    return {
        "schema_version": 2,
        "current_identity_mode": identity_mode,
        "client_key_mode": key_mode,
        "route_inventory": routes,
        "production_environments": production_envs,
        "simultaneous_cutover_allowed": False,
        "spending_limits_mandatory": False,
        "applications": applications,
        "summary": {
            "total_applications": len(applications),
            "ready_for_authenticated_cutover": ready_count,
            "pending_prerequisites": len(applications) - ready_count,
        },
        "stages": [
            {
                "id": stage_id,
                "description": desc,
                "status": (
                    "completed"
                    if (stage_id == "stage_1_inventory" and bool(routes))
                    or (stage_id == "stage_2_provision" and bool(applications) and all(a["active_key_count"] > 0 and a["has_explicit_grants"] for a in applications))
                    or (stage_id == "stage_3_isolated_validation" and bool(applications) and ready_count == len(applications))
                    or (stage_id == "stage_6_disable_cooperative" and identity_mode == "authenticated")
                    else "pending"
                ),
            }
            for stage_id, desc in MIGRATION_STAGES
        ],
    }


__all__ = ["MIGRATION_STAGES", "MigrationState", "build_client_migration_plan"]
