"""Authority-specific mutation for Python adaptive capacity decisions."""
from __future__ import annotations

from typing import Any, Mapping


def _reconcile_uncertain_publication(
    *,
    client: Any,
    expected_generation: int,
    expected_fingerprint: str,
    target: str,
    cap: int,
    expected_adaptive_caps: Mapping[str, int],
    expected_overrides: Mapping[str, Any],
    prior_receipt: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """Reconcile an uncertain publication against the full installed policy identity.

    Returns an affirmative observed receipt dict ONLY when the authority's
    epoch, revision, exact canonical fingerprint, generation, intended target
    cap, and all other approved caps/overrides match. Returns ``None`` otherwise.
    """
    if not expected_fingerprint or not str(expected_fingerprint).strip():
        return None
    if not hasattr(client, "snapshot") or not hasattr(client, "capacity"):
        return None
    snap = client.snapshot()
    detail = dict(getattr(snap, "detail", {}) or {})
    cap_view = dict(client.capacity() or {})

    try:
        rb_epoch = int(detail.get("authority_epoch", 0) or 0)
        rb_revision = int(detail.get("policy_revision", 0) or 0)
    except (TypeError, ValueError):
        return None
    rb_fingerprint = str(detail.get("policy_fingerprint", "") or "")
    if rb_epoch <= 0 or rb_revision <= 0 or not rb_fingerprint:
        return None

    # LOC-R31-019: Require EXACT match against the compiled intended policy image
    # fingerprint so a partial or unrelated policy (e.g., mismatched global,
    # account, or client caps) can NEVER be treated as a committed mutation.
    if rb_fingerprint != str(expected_fingerprint):
        return None

    # R30-027: Require affirmative runtime_generation match; missing generation fails closed.
    if "runtime_generation" not in detail or detail["runtime_generation"] is None:
        return None
    try:
        if int(detail["runtime_generation"]) != int(expected_generation):
            return None
    except (TypeError, ValueError):
        return None

    # Verify monotonic revision, same epoch, and changed fingerprint when prior receipt exists.
    if isinstance(prior_receipt, Mapping):
        prior_epoch = prior_receipt.get("authority_epoch")
        if prior_epoch is not None:
            try:
                if int(prior_epoch) > 0 and rb_epoch != int(prior_epoch):
                    return None
            except (TypeError, ValueError):
                return None
        prior_rev = prior_receipt.get("policy_revision")
        if prior_rev is not None:
            try:
                if rb_revision < int(prior_rev):
                    return None
            except (TypeError, ValueError):
                return None
        prior_fp = str(prior_receipt.get("fingerprint", "") or "")
        if prior_fp and rb_fingerprint == prior_fp and rb_revision == int(prior_rev or 0):
            return None

    installed_caps = cap_view.get("installed_target_caps")
    if not isinstance(installed_caps, Mapping):
        return None

    # Confirm the intended target cap is installed.
    try:
        if int(installed_caps.get(target)) != int(cap):
            return None
    except (TypeError, ValueError):
        return None

    # Confirm all other active operator overrides and adaptive caps remain intact.
    for ov_target, ov_val in (expected_overrides or {}).items():
        if ov_target not in installed_caps:
            return None
        try:
            ov_cap = int(ov_val.get("cap", ov_val) if isinstance(ov_val, Mapping) else ov_val)
            if int(installed_caps[ov_target]) != ov_cap:
                return None
        except (TypeError, ValueError):
            return None

    for ad_target, ad_cap in expected_adaptive_caps.items():
        if ad_target in (expected_overrides or {}):
            continue
        if ad_target not in installed_caps:
            return None
        try:
            if int(installed_caps[ad_target]) != int(ad_cap):
                return None
        except (TypeError, ValueError):
            return None

    return {
        "runtime_generation": int(expected_generation),
        "policy_revision": rb_revision,
        "fingerprint": rb_fingerprint,
        "authority_epoch": rb_epoch,
        "reconciled_after_uncertain_publish": True,
    }


class GoCapacityPolicyMutator:
    """Publish Python planner decisions to the Go physical authority.

    The planner remains the sole decision engine. This adapter only turns its
    approved target limit into a complete Go policy image and commits that
    image through the operator client's CAS and fingerprint readback path.
    """

    def __init__(self, runtime: Any) -> None:
        self._runtime = runtime

    def apply_target_limit(self, controller: Any, target_key: str,
                           limit: int) -> bool:
        runtime = self._runtime
        lock = getattr(runtime, "_publication_lock", None)
        if lock is None:
            return False
        with lock:
            generation = getattr(runtime, "generation", None)
            if generation is None or not any(
                    item is controller
                    for item in (getattr(generation, "controllers", {}) or {}).values()):
                return False
            client = getattr(runtime, "go_capacity_client", None)
            operator = getattr(runtime, "go_operator_client", None)
            if client is None or operator is None:
                return False
            target = str(target_key or "")
            try:
                cap = int(limit)
            except (TypeError, ValueError):
                return False
            if not target or cap <= 0:
                return False
            prior_receipt = getattr(runtime, "_go_policy_receipt", None)
            target_overrides = dict(
                getattr(runtime, "_go_target_overrides", {}) or {})
            adaptive_caps = dict(
                getattr(runtime, "_go_adaptive_target_caps", {}) or {})
            adaptive_caps[target] = cap
            from gateway.runtime.composition_go import (
                build_intended_go_policy_snapshot,
                canonical_policy_snapshot_fingerprint,
                publish_go_policy_for_generation,
            )
            try:
                intended_snap = build_intended_go_policy_snapshot(
                    generation.config,
                    target_overrides=target_overrides,
                    adaptive_target_caps=adaptive_caps,
                )
                intended_fingerprint = canonical_policy_snapshot_fingerprint(intended_snap)
            except Exception as exc:
                runtime._adaptive_policy_mutation_error = type(exc).__name__
                return False
            try:
                receipt = publish_go_policy_for_generation(
                    generation.config,
                    generation.generation,
                    target_overrides=target_overrides,
                    adaptive_target_caps=adaptive_caps,
                    client=client,
                    operator_client=operator,
                )
            except Exception as exc:
                # A response can be lost after CAS. Reconcile the COMPLETE
                # installed policy identity (epoch, revision, exact canonical
                # fingerprint of the compiled policy image, generation, target
                # cap, and all other approved caps/overrides) before treating
                # the mutation as committed.
                try:
                    reconciled = _reconcile_uncertain_publication(
                        client=client,
                        expected_generation=int(generation.generation),
                        expected_fingerprint=intended_fingerprint,
                        target=target,
                        cap=cap,
                        expected_adaptive_caps=adaptive_caps,
                        expected_overrides=target_overrides,
                        prior_receipt=prior_receipt if isinstance(prior_receipt, Mapping) else None,
                    )
                    if reconciled is not None:
                        runtime._go_adaptive_target_caps = adaptive_caps
                        runtime._go_policy_receipt = reconciled
                        runtime._adaptive_policy_mutation_error = ""
                        return True
                except Exception:
                    pass
                runtime._adaptive_policy_mutation_error = (
                    type(exc).__name__)
                return False
            runtime._go_adaptive_target_caps = adaptive_caps
            runtime._go_policy_receipt = receipt
            runtime._adaptive_policy_mutation_error = ""
            return True
