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
    observing: bool | None = None,
    partial: bool | None = None,
    reason: str = "",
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
    if observing is not None:
        out["observing"] = bool(observing)
    if partial is not None:
        out["partial"] = bool(partial)
    if reason:
        out["reason"] = str(reason)
    if detail:
        out["detail"] = str(detail)
    return out


def _adaptive_enforce_evidence(active_generation: Any) -> dict[str, Any]:
    """Generation-bound evidence that enforce mode is actually enforcing.

    ``adaptive_capacity_mode="enforce"`` alone is a configuration word, not an
    operational fact. The planner applies decisions through each admission
    controller (gateway/admission_outcomes.py ``apply_decision``), and a
    controller is fenced to a runtime generation via
    ``publish_runtime_generation`` at publication. Operational evidence is a
    controller fenced to THIS generation that either carries an installed
    capacity mutation authority (Go-authoritative deployments, installed by
    gateway/runtime/admission_publication.py) or already shows an applied
    planner adjustment (python-authority deployments). Discovery,
    observations, or a controller from a retired generation prove nothing.
    """
    controllers = getattr(active_generation, "controllers", None)
    if not isinstance(controllers, Mapping):
        return {"enforced": False, "controller_generation": None}
    try:
        generation_num = int(getattr(active_generation, "generation", 0) or 0)
    except (TypeError, ValueError):
        generation_num = 0
    for controller in controllers.values():
        if not getattr(controller, "_runtime_generation_published", False):
            continue
        try:
            fenced = int(getattr(controller, "_runtime_generation", 0) or 0)
        except (TypeError, ValueError):
            continue
        if fenced != generation_num:
            continue
        mutator_reader = getattr(controller, "get_capacity_policy_mutator", None)
        mutator = (
            mutator_reader() if callable(mutator_reader)
            else getattr(controller, "_capacity_policy_mutator", None)
        )
        if getattr(mutator, "apply_target_limit", None) is not None:
            return {"enforced": True, "controller_generation": fenced}
        adjustments = getattr(controller, "_last_capacity_adjustment", None)
        if isinstance(adjustments, Mapping) and adjustments:
            return {"enforced": True, "controller_generation": fenced}
    return {"enforced": False, "controller_generation": None}


def _vector_worker_check(active_generation: Any) -> dict[str, Any]:
    """Generation-bound vector worker verification projection.

    ``vector_worker_verified`` had NO producer: every gateway reference was a
    read of that attribute, so any True value was a manually asserted flag,
    not evidence. Until a real generation-bound worker check exists (a socket
    probe is deliberately NOT invented here), report an explicit unavailable
    projection. The generation number is part of the projection so the check
    is invalidated on every generation change (restart, UID or socket change
    all publish a new generation).
    """
    try:
        generation_num = int(getattr(active_generation, "generation", 0) or 0)
    except (TypeError, ValueError):
        generation_num = 0
    return {
        "verified": False,
        "reason": "unavailable_no_worker_check",
        "generation": generation_num,
    }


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
    adaptive_profiles = getattr(active_config, "adaptive_target_profiles", None) or {}
    # R35 finding 12: no producer ever wrote ``vector_worker_verified``; the
    # only references were reads, so the bare flag was unsupported. Report an
    # explicit, generation-bound projection instead of an invented check.
    adaptive_evidence = _adaptive_enforce_evidence(active_generation)
    vector_worker = _vector_worker_check(active_generation)
    vector_worker_verified = bool(vector_worker["verified"])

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
                f"worker_verified={vector_worker['verified']}"
                f"({vector_worker['reason']}), generation={vector_worker['generation']}"
            ),
        ),
        # LOC-R35-008 / review finding 12: disabled and shadow modes are NOT
        # operational; only enforce with generation-bound authority evidence
        # is. Shadow reports the observing mode explicitly.
        "adaptive_capacity": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=True,
            enabled=adaptive_enabled,
            operational=bool(
                adaptive_mode == "enforce" and adaptive_evidence["enforced"]
            ),
            observing=(adaptive_mode == "shadow"),
            synthetic_qualification=_syn_state("adaptive_capacity"),
            live_qualification=_live_state("adaptive_capacity"),
            detail=(
                f"adaptive_capacity_mode={adaptive_mode}"
                + (
                    f", enforce_controller_generation={adaptive_evidence['controller_generation']}"
                    if adaptive_mode == "enforce"
                    else ""
                )
            ),
        ),
        # The parent's enforcement verdict is computed ONCE above:
        # adaptive_capacity is operational only in enforce mode WITH
        # generation-bound controller evidence. Child profiles inherit
        # that verdict and add their own current target evidence — a
        # shadow profile can be configured and observing, but must NEVER
        # report active enforcement (review finding: configured cache-aware
        # profiles under adaptive_mode="shadow" reported operational).
        "cache_aware_adaptive_profiles": _entry(
            implemented=True,
            implementation="complete",
            runtime_wired=bool(
                adaptive_mode == "enforce" and adaptive_evidence["enforced"]
            ),
            enabled=bool(adaptive_enabled and adaptive_profiles),
            observing=bool(adaptive_profiles) and adaptive_mode != "enforce",
            operational=bool(
                adaptive_enabled
                and adaptive_profiles
                and adaptive_mode == "enforce"
                and adaptive_evidence["enforced"]
            ),
            synthetic_qualification=_syn_state("adaptive_capacity"),
            live_qualification=_live_state("adaptive_capacity"),
            detail=(
                f"registered_profiles={len(adaptive_profiles)}"
                + (
                    ", parent_enforcement_verified"
                    if adaptive_mode == "enforce" and adaptive_evidence["enforced"]
                    else f", parent_mode={adaptive_mode} without enforce evidence"
                )
            ),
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
        # Review finding 12: the presence of a controller is NOT completion.
        # ``schedule_if_eligible`` / ``run_due_once`` currently have no
        # gateway caller -- no owner schedules, runs, accounts for, and
        # cancels preservation work. Completion condition: an owner that
        # schedules eligible intents, runs due work, accounts for its
        # outcomes (settlement/uncertain cost), and cancels work on
        # generation retirement, auth change, and foreground demand. Until
        # that owner is wired, report the partial, not-operational state.
        "predictive_preservation": _entry(
            implemented=True,
            implementation="partial",
            runtime_wired=False,
            enabled=pres_enabled,
            operational=False,
            partial=True,
            reason="no_qualified_provider_path",
            synthetic_qualification=_syn_state("cache_affinity"),
            live_qualification=_live_state("cache_affinity"),
            detail="disabled by default until separately qualified",
        ),
    }


__all__ = ["build_feature_status"]
