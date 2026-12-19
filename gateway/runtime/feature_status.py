"""Evidence-backed unified feature-status projection (LOC-R24-05, R30-033).

Distinguishes implementation completeness, runtime wiring, configuration,
operational status, synthetic qualification, and live qualification.
Absent qualification receipts ALWAYS default to ``"pending"``, never ``"passed"``.
"""
from __future__ import annotations

from typing import Any, Mapping


def _entry(
    *,
    implemented: bool,
    implementation: str,
    runtime_wired: bool,
    enabled: bool,
    operational: bool,
    synthetic_qualification: str,
    live_qualification: str,
    detail: str = "",
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "implemented": bool(implemented),
        "implementation": str(implementation),
        "runtime_wired": bool(runtime_wired),
        "enabled": bool(enabled),
        "configured": bool(enabled),
        "operational": bool(operational),
        "synthetic_qualification": str(synthetic_qualification),
        "live_qualification": str(live_qualification),
    }
    if detail:
        out["detail"] = str(detail)
    return out


def build_feature_status(
    *,
    active_config: Any = None,
    active_generation: Any = None,
    batch_policy: Mapping[str, Any] | None = None,
    qualification_evidence: Mapping[str, Any] | None = None,
) -> dict[str, dict[str, Any]]:
    """Build the canonical, evidence-backed feature-status projection.

    Never defaults absent synthetic or live qualification receipts to ``"passed"``.
    """
    evidence = qualification_evidence if isinstance(qualification_evidence, Mapping) else {}

    def _live_state(feature_key: str) -> str:
        item = evidence.get(feature_key)
        if isinstance(item, Mapping):
            val = str(item.get("live_qualification", "") or "").strip().lower()
            if val in {"passed", "verified", "pending", "failed", "blocked", "unsupported"}:
                return val
        return "pending"

    def _syn_state(feature_key: str) -> str:
        item = evidence.get(feature_key)
        if isinstance(item, Mapping):
            val = str(item.get("synthetic_qualification", "") or "").strip().lower()
            if val in {"passed", "verified", "pending", "failed", "not_applicable"}:
                return val
        return "pending"

    identity_mode = str(getattr(active_config, "client_identity_mode", "cooperative") or "cooperative").lower()
    auth_enabled = identity_mode == "authenticated"
    client_key_mode = str(getattr(active_config, "client_key_mode", "unified") or "unified").lower()

    transport_backend = str(
        getattr(active_generation, "transport_backend", None)
        or getattr(active_config, "transport_backend", None)
        or "python"
    ).lower()
    # R30-033: Shadow mode is NOT active Vector execution.
    vector_active = transport_backend == "vector"
    vector_socket = str(
        getattr(active_generation, "vector_transport_socket", "")
        or getattr(active_config, "vector_transport_socket", "")
        or ""
    )

    # LOC-R35-008: the canonical control is adaptive_capacity_mode
    # (disabled/shadow/enforce). There is no adaptive_capacity_enabled flag
    # on GatewayConfig; a nonexistent attribute must never default to True.
    adaptive_mode = str(
        getattr(active_config, "adaptive_capacity_mode", "shadow") or "shadow"
    ).lower()
    adaptive_enabled = adaptive_mode != "disabled"
    bp = batch_policy if isinstance(batch_policy, Mapping) else {}
    batch_enabled = bool(bp.get("enabled", False))
    native_executors = bp.get("native_providers") or bp.get("native_executors") or ()
    native_batch_enabled = bool(batch_enabled and (bool(native_executors) or bool(bp.get("native_enabled", False))))
    microbatch_enabled = bool(getattr(active_config, "microbatch_enabled", False))

    cache_opt_mode = str(
        getattr(active_generation, "cache_optimization_mode", None)
        or getattr(active_config, "cache_optimization_mode", "observe")
        or "observe"
    ).lower()
    affinity_enabled = cache_opt_mode != "disabled"
    pres_enabled = bool(
        getattr(active_generation, "cache_preservation_enabled", False)
        or getattr(active_config, "cache_preservation_enabled", False)
    )
    pres_ctrl = getattr(active_generation, "preservation_controller", None)
    adaptive_profiles = getattr(active_config, "adaptive_target_profiles", None) or {}
    vector_worker_verified = bool(
        getattr(active_generation, "vector_worker_verified", False)
    )

    return {
        "provider_qualification": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=True,
            enabled=True,
            operational=True,
            synthetic_qualification=_syn_state("provider_qualification"),
            live_qualification=_live_state("provider_qualification"),
            detail="bounded runner implemented; live execution requires explicit authorization",
        ),
        "authenticated_credentials": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=True,
            enabled=auth_enabled,
            operational=auth_enabled,
            synthetic_qualification=_syn_state("authenticated_credentials"),
            live_qualification=_live_state("authenticated_credentials"),
            detail=f"identity_mode={identity_mode}, key_mode={client_key_mode}",
        ),
        # LOC-R32-020: A configured socket path alone is NEVER proof of an operational worker.
        "vector_transport": _entry(
            implemented=True,
            implementation="partial",
            runtime_wired=bool(vector_active and vector_socket),
            enabled=vector_active,
            operational=bool(vector_active and vector_socket and vector_worker_verified),
            synthetic_qualification=_syn_state("vector_transport"),
            live_qualification=_live_state("vector_transport"),
            detail=(
                f"active_backend={transport_backend}, socket_configured={bool(vector_socket)}, "
                f"worker_verified={vector_worker_verified}"
            ),
        ),
        "adaptive_capacity": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=True,
            enabled=adaptive_enabled,
            operational=adaptive_enabled,
            synthetic_qualification=_syn_state("adaptive_capacity"),
            live_qualification=_live_state("adaptive_capacity"),
            detail=f"adaptive_capacity_mode={adaptive_mode}",
        ),
        "cache_aware_adaptive_profiles": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=True,
            enabled=bool(adaptive_enabled and adaptive_profiles),
            operational=bool(adaptive_enabled and adaptive_profiles),
            synthetic_qualification=_syn_state("adaptive_capacity"),
            live_qualification=_live_state("adaptive_capacity"),
            detail=f"registered_profiles={len(adaptive_profiles)}",
        ),
        "native_batch": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=True,
            enabled=native_batch_enabled,
            operational=native_batch_enabled,
            synthetic_qualification=_syn_state("native_batch"),
            live_qualification=_live_state("native_batch"),
        ),
        "microbatch": _entry(
            implemented=True,
            implementation="partial",
            runtime_wired=False,
            enabled=microbatch_enabled,
            operational=False,
            synthetic_qualification=_syn_state("microbatch"),
            live_qualification=_live_state("microbatch"),
            detail="opt-in; requires verified multi-request backend contract",
        ),
        "cache_affinity": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=True,
            enabled=affinity_enabled,
            operational=affinity_enabled,
            synthetic_qualification=_syn_state("cache_affinity"),
            live_qualification=_live_state("cache_affinity"),
            detail=f"mode={cache_opt_mode}",
        ),
        "passive_prefix_characterization": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=True,
            enabled=affinity_enabled,
            operational=affinity_enabled,
            synthetic_qualification=_syn_state("cache_affinity"),
            live_qualification=_live_state("cache_affinity"),
        ),
        "learned_cache_locality": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=True,
            enabled=affinity_enabled,
            operational=affinity_enabled,
            synthetic_qualification=_syn_state("cache_affinity"),
            live_qualification=_live_state("cache_affinity"),
        ),
        "economic_cache_routing": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=True,
            enabled=(cache_opt_mode == "active"),
            operational=(cache_opt_mode == "active"),
            synthetic_qualification=_syn_state("cache_affinity"),
            live_qualification=_live_state("cache_affinity"),
            detail=f"mode={cache_opt_mode}",
        ),
        "predictive_preservation": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=(pres_ctrl is not None),
            enabled=pres_enabled,
            operational=bool(pres_enabled and pres_ctrl is not None),
            synthetic_qualification=_syn_state("cache_affinity"),
            live_qualification=_live_state("cache_affinity"),
            detail="disabled by default until separately qualified",
        ),
    }


__all__ = ["build_feature_status"]
