"""The capacity inspector: the limit in force per provider target, and why.

A READ-ONLY projection. It owns no limit, decides no limit and never
mutates capacity: it reports what each owner says, and names the owner
that said it.

Four limit classes, one owner each:

- CONFIGURED -- what the deployment DECLARED: the operator's target
  override, the admission scope's model ceiling, the provider's ceiling,
  the gateway ceiling. The admission controller publishes the declared
  ceilings.
- QUALIFIED -- the limit the AUTHORITY accepted. Under Go-authoritative
  serving that is the cap the sidecar has installed for the target; in
  Python serving it is the limit the adaptive planner has QUALIFIED (a
  candidate is not qualified until its experiment is promoted).
- LEARNED -- the limit the system derived from measured behavior. The
  admission controller publishes it.
- EFFECTIVE -- the limit actually in force now.

The ADJUSTMENT REASON says why the effective limit differs from the
configured one. The QUALIFICATION REASON says why the qualified limit is
the limit it is: a measurement approved it, the authority installed it,
or it was merely DECLARED by the deployment. A ceiling nobody measured
says so, in the row that reports it.

The RECOVERY STATE says where the target is in the
adaptive recovery cycle (frozen, probing, rollback pending, at the
floor, contracted, recovering, ready).

Under Go-authoritative serving the ENFORCED limit belongs to the
sidecar, so the qualified and effective columns come from the
authority's OWN capacity view, never from the Python controller's
opinion: a controller's learned limit is then advisory, and the report
says so.

Everything in the report is content-free: identifiers, limits, counts
and typed reasons. No prompt or response content is read or reported.
"""

from __future__ import annotations

import time
from typing import Any, Dict, Iterable, List, Optional, Tuple

from gateway.router.target_identity import (
    parse_target_identity,
    serialize_target_identity,
)
from gateway.runtime.go_protocol import scope_key

#: The report's limit classes, in the order they narrow. The narrowest
#: applicable cap is the one in force.
LIMIT_CLASSES = ("configured", "qualified", "learned", "effective")


def _canonical_target_id(target_key: str) -> str:
    """Normalize a dispatch target key to the identity the authority keys caps by.

    The authority's installed target caps are keyed by the canonical
    serialized dispatch identity. A key that cannot be parsed is used
    as it stands: an unparseable key proves nothing, so the inspector
    reports "no cap" rather than guessing at one.
    """
    try:
        return serialize_target_identity(parse_target_identity(str(target_key or "")))
    except ValueError:
        return str(target_key or "")


def _scope_key(*parts: str) -> str:
    """The composite scope key the authority renders its scope caps under."""
    return scope_key(*parts)


def _target_parts(row: Dict[str, Any]) -> Tuple[str, str, str, str, str]:
    """The (provider, account, environment, model, endpoint) the AUTHORITY keys by.

    The authority keys its scope caps by the PINNED EXECUTABLE identity,
    so the target key is the authority's own answer to "which scope is
    this?". The controller's route fields are the fallback for a target
    key that does not parse.
    """
    try:
        identity = parse_target_identity(str(row.get("target_key", "") or ""))
        return (identity.provider, identity.account, identity.environment,
                identity.model, identity.endpoint)
    except ValueError:
        return (str(row.get("provider_id", "") or ""),
                str(row.get("account_id", "") or ""),
                str(row.get("environment", "") or ""),
                str(row.get("model", "") or ""),
                str(row.get("endpoint", "") or ""))


def _controller_items(controllers: Any) -> Iterable[Tuple[str, Any]]:
    """The (key, controller) pairs to inspect, from a mapping or a sequence."""
    if controllers is None:
        return []
    if isinstance(controllers, dict):
        return list(controllers.items())
    try:
        return [("", controller) for controller in controllers]
    except TypeError:
        return []


def _controller_inspection(controller: Any) -> Tuple[Dict[str, Any], str]:
    """One controller's own capacity facts, and the failure that hid them.

    A controller that cannot publish its facts is NOT the same as a
    controller with no facts: the first is an error the operator must
    see, the second is an honest empty report. The error is reported by
    TYPE only, so no content can ride along with it.
    """
    if isinstance(controller, dict):
        return controller, ""
    getter = getattr(controller, "capacity_inspection", None)
    if getter is None:
        return {}, ""
    try:
        inspection = getter()
    except Exception as exc:
        return {}, type(exc).__name__
    if not isinstance(inspection, dict):
        return {}, "unexpected_inspection_shape"
    return inspection, ""


def _installed_caps(authority_view: Any) -> Dict[str, Any]:
    """The caps the authority reports as INSTALLED, plus its defaults."""
    view = authority_view if isinstance(authority_view, dict) else {}

    def _int_map(key: str) -> Dict[str, int]:
        raw = view.get(key)
        if not isinstance(raw, dict):
            return {}
        out: Dict[str, int] = {}
        for name, value in raw.items():
            try:
                limit = int(value)
            except (TypeError, ValueError):
                continue
            if limit > 0:
                out[str(name)] = limit
        return out

    def _int(key: str) -> Optional[int]:
        try:
            value = int(view.get(key, 0) or 0)
        except (TypeError, ValueError):
            return None
        return value if value > 0 else None

    return {
        "reported": bool(view),
        "view": view,
        "target_caps": _int_map("installed_target_caps"),
        "provider_caps": _int_map("installed_provider_caps"),
        "model_caps": _int_map("installed_model_caps"),
        "account_caps": _int_map("installed_account_caps"),
        "credential_caps": _int_map("installed_credential_caps"),
        "client_caps": _int_map("installed_client_caps"),
        "gateway_capacity": _int("gateway_capacity"),
        "default_provider_cap": _int("default_provider_cap"),
        "default_model_cap": _int("default_model_cap"),
        "default_credential_cap": _int("default_credential_cap"),
        "default_client_cap": _int("default_client_cap"),
    }


def _authority_enforced_caps(row: Dict[str, Any],
                             caps: Dict[str, Any]) -> List[Tuple[int, str]]:
    """The caps the authority ENFORCES for one target, narrowest last.

    Only the scopes that are a property of the TARGET are considered:
    the gateway, provider, account, model and target scopes. The
    credential and client scopes belong to a REQUEST, not to a target,
    so they are not folded into a per-target limit.
    """
    enforced: List[Tuple[int, str]] = []
    target_cap = caps["target_caps"].get(_canonical_target_id(
        str(row.get("target_key", "") or "")))
    if target_cap:
        enforced.append((int(target_cap), "target_cap"))
    provider, account, _environment, model, _endpoint = _target_parts(row)
    provider_cap = caps["provider_caps"].get(provider)
    if provider_cap:
        enforced.append((int(provider_cap), "provider_cap"))
    elif caps["default_provider_cap"]:
        enforced.append((int(caps["default_provider_cap"]),
                         "default_provider_cap"))
    if provider and account:
        account_cap = caps["account_caps"].get(_scope_key(provider, account))
        if account_cap:
            enforced.append((int(account_cap), "account_cap"))
    if provider and account and model:
        model_cap = caps["model_caps"].get(_scope_key(provider, account, model))
        if model_cap:
            enforced.append((int(model_cap), "model_cap"))
        elif caps["default_model_cap"]:
            enforced.append((int(caps["default_model_cap"]),
                             "default_model_cap"))
    if caps["gateway_capacity"]:
        enforced.append((int(caps["gateway_capacity"]), "gateway_capacity"))
    return enforced


def _target_row(target: Dict[str, Any], inspection: Dict[str, Any]) -> Dict[str, Any]:
    """One target's report row, before the authority's view is merged."""
    adaptive = inspection.get("adaptive")
    if not isinstance(adaptive, dict):
        adaptive = {}
    row = {
        "target_key": str(target.get("target_key", "") or ""),
        "scope": str(target.get("scope", "") or ""),
        "provider_id": str(target.get("provider_id", "") or ""),
        "account_id": str(target.get("account_id", "") or ""),
        "environment": str(target.get("environment", "") or ""),
        "endpoint": str(target.get("endpoint", "") or ""),
        "model": str(target.get("model", "") or target.get("scope", "") or ""),
        "configured_limit": target.get("configured_limit"),
        "configured_source": str(target.get("configured_source", "") or ""),
        "qualified_limit": None,
        "qualified_source": "not_qualified",
        "qualification_reason": "",
        "qualified_candidate": None,
        "qualified_candidate_state": "",
        "learned_limit": target.get("learned_limit"),
        "learned_source": ("adaptive_limit" if target.get("learned_limit")
                           is not None else "none"),
        "effective_limit": target.get("effective_limit"),
        "effective_source": "python_admission_limit",
        "adjustment_reason": str(target.get("adjustment_reason", "") or ""),
        "recovery_state": str(target.get("recovery_state", "") or ""),
        "recovery_reason": str(target.get("recovery_reason", "") or ""),
        "operator_override_limit": target.get("operator_override_limit"),
        "operator_override_reason": str(
            target.get("operator_override_reason", "") or ""),
        "active": int(target.get("active", 0) or 0),
        "queued": int(target.get("queued", 0) or 0),
        "adaptive_frozen": bool(adaptive.get("frozen", False)),
        "adaptive_mode": str(adaptive.get("mode", "") or ""),
        "mutation_authority": str(adaptive.get("mutation_authority", "") or ""),
        "experiment": target.get("experiment"),
        "authority_enforced": False,
    }
    return row


def _merge_python_authority(row: Dict[str, Any], target: Dict[str, Any],
                            adaptive: Dict[str, Any]) -> None:
    """Python serving: the controller's admission path is the authority.

    The QUALIFIED limit is the limit that was QUALIFIED: the limit the
    planner approved, or -- while a candidate is under evaluation -- the
    limit that is STILL approved, because a candidate is not qualified
    until its experiment is promoted. When nothing was qualified by
    adaptation, the declared limit is what is in force, and the report
    says that instead of borrowing the planner's vocabulary.
    """
    experiment = target.get("experiment")
    state = ""
    if isinstance(experiment, dict):
        state = str(experiment.get("state", "") or "")
    if state in {"PROBING", "EVALUATING", "ROLLBACK_PENDING"}:
        try:
            previous_limit = int(experiment.get("previous_limit"))
        except (TypeError, ValueError):
            previous_limit = None
        row["qualified_limit"] = previous_limit or target.get("effective_limit")
        row["qualified_source"] = "planner_approved_limit"
        row["qualification_reason"] = (
            "the previously approved limit is in force while a candidate is "
            "evaluated")
        try:
            row["qualified_candidate"] = int(experiment.get("candidate_limit")) or None
        except (TypeError, ValueError):
            row["qualified_candidate"] = None
        row["qualified_candidate_state"] = state
    else:
        row["qualified_limit"] = target.get("effective_limit")
        row["qualified_source"] = (
            "planner_approved_limit"
            if str(adaptive.get("mutation_authority", "") or "") == "phase2_planner"
            else "declared_limit")
        row["qualification_reason"] = (
            "the adaptive planner qualified this limit"
            if str(adaptive.get("mutation_authority", "") or "") == "phase2_planner"
            else "the configured ceiling was declared by the deployment; no "
                 "measurement qualified it")


def _merge_go_authority(row: Dict[str, Any], caps: Dict[str, Any]) -> None:
    """Go serving: the sidecar enforces the caps; the report reads them there."""
    if not caps.get("reported"):
        # Go serving: the sidecar enforces the limit. An authority that
        # did not report proves nothing, so the report says so instead
        # of falling back to the controller's advisory limit.
        row["qualified_limit"] = None
        row["qualified_source"] = "authority_unavailable"
        row["qualification_reason"] = (
            "the authority did not report its capacity view, so no limit is "
            "qualified")
        row["effective_limit"] = None
        row["effective_source"] = "authority_unavailable"
        row["adjustment_reason"] = (
            "the authority did not report its capacity view")
        return
    target_cap = caps["target_caps"].get(_canonical_target_id(
        str(row.get("target_key", "") or "")))
    if target_cap:
        row["qualified_limit"] = int(target_cap)
        row["qualified_source"] = "authority_installed_target_cap"
        row["qualification_reason"] = (
            "the authority installed this cap for the target")
    enforced = _authority_enforced_caps(row, caps)
    if enforced:
        limit, scope = min(enforced)
        row["effective_limit"] = int(limit)
        row["effective_source"] = scope
        row["authority_enforced"] = True
        if row.get("qualified_limit") is None:
            row["qualified_limit"] = int(limit)
            row["qualified_source"] = "authority_scope_cap"
            row["qualification_reason"] = (
                "the authority qualifies this limit through the %s scope"
                % scope)
        reason = "the %s binds at %d" % (scope, int(limit))
        if row.get("operator_override_reason"):
            reason += " (operator override: %s)" % row["operator_override_reason"]
        row["adjustment_reason"] = reason
    else:
        row["effective_source"] = "authority_reports_no_cap"
        row["qualified_source"] = ("authority_reports_no_target_cap"
                                   if not target_cap else
                                   "authority_installed_target_cap")
        row["qualification_reason"] = (
            "the authority reports no cap for this target, so no limit is "
            "qualified")
        row["effective_limit"] = None


def inspect_capacity(*, controllers: Any = None,
                     authority_view: Any = None,
                     mode: str = "python",
                     now: Optional[float] = None) -> Dict[str, Any]:
    """Build the per-provider-target capacity report.

    ``controllers`` maps a controller key to an admission controller (or
    to a controller's own inspection dict). ``authority_view`` is the
    authority's CAPACITY view -- the sidecar's GetCapacity body -- or
    None when no authority reports one.

    Never raises: an unreadable input yields an unknown column, never a
    guessed one. A missing authority view is reported as unavailable,
    not as "no limits".
    """
    observed_at = float(now) if now is not None else time.time()
    mode = str(mode or "python").lower()
    caps = _installed_caps(authority_view)
    rows: List[Dict[str, Any]] = []
    errors: List[Dict[str, Any]] = []
    for key, controller in _controller_items(controllers):
        inspection, error = _controller_inspection(controller)
        if error:
            errors.append({"controller": str(key), "error": error})
            continue
        if not inspection:
            continue
        adaptive = inspection.get("adaptive")
        if not isinstance(adaptive, dict):
            adaptive = {}
        for target in inspection.get("targets") or []:
            if not isinstance(target, dict):
                continue
            row = _target_row(target, inspection)
            if mode == "go":
                _merge_go_authority(row, caps)
            else:
                _merge_python_authority(row, target, adaptive)
            rows.append(row)
    rows.sort(key=lambda item: (str(item.get("target_key", "")),
                                str(item.get("provider_id", ""))))
    summary = {
        "targets": len(rows),
        "overridden": sum(1 for row in rows
                          if row.get("operator_override_limit")),
        "contracted": sum(1 for row in rows
                          if row.get("recovery_state") == "contracted"),
        "recovering": sum(1 for row in rows
                          if row.get("recovery_state") == "recovering"),
        "probing": sum(1 for row in rows
                       if row.get("recovery_state") == "probing"),
        "frozen": sum(1 for row in rows
                      if row.get("recovery_state") == "frozen"),
        "at_floor": sum(1 for row in rows
                        if row.get("recovery_state") == "at_floor"),
        "unqualified": sum(1 for row in rows
                           if row.get("qualified_limit") is None),
        "authority_enforced": sum(1 for row in rows
                                  if row.get("authority_enforced")),
    }
    view = caps.get("view") if isinstance(caps.get("view"), dict) else {}
    authority = {
        "reported": bool(caps.get("reported")),
        "gateway_capacity": caps.get("gateway_capacity"),
        "default_provider_cap": caps.get("default_provider_cap"),
        "default_model_cap": caps.get("default_model_cap"),
        "default_credential_cap": caps.get("default_credential_cap"),
        "default_client_cap": caps.get("default_client_cap"),
        "installed_target_caps": len(caps.get("target_caps") or {}),
        "installed_provider_caps": len(caps.get("provider_caps") or {}),
        "installed_model_caps": len(caps.get("model_caps") or {}),
        "installed_account_caps": len(caps.get("account_caps") or {}),
        "installed_credential_caps": len(caps.get("credential_caps") or {}),
        "installed_client_caps": len(caps.get("client_caps") or {}),
        "authority_instance_id": str(view.get("authority_instance_id", "") or ""),
        "authority_epoch": view.get("authority_epoch"),
        "policy_revision": view.get("policy_revision"),
        "policy_fingerprint": str(view.get("policy_fingerprint", "") or ""),
        "recovery_pending": view.get("recovery_pending"),
        "draining": view.get("draining"),
    }
    return {
        "authority_mode": mode,
        "generated_at": observed_at,
        "limit_classes": list(LIMIT_CLASSES),
        "authority": authority,
        "targets": rows,
        "summary": summary,
        "errors": errors,
    }
