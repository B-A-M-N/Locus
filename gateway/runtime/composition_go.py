"""The Go capacity publication and recovery plane of the runtime.

The runtime composes a serving runtime; the GO capacity authority is
a SEPARATE authority that must be told about the policy and, after a
restart, about the reservations whose ownership nobody holds. Those
duties are not runtime composition, so they live here: this module
owns the policy image built from the configuration, the publication of
that image to the Go authority (directly or through the operator
broker), the recovery of reservations after a restart, and the
reconciliation of the target overrides.

Nothing here decides capacity: the Go authority is the only capacity
authority, and this module only publishes policy and reports what it
published.
"""

import hashlib
import json
import os
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, List, Mapping, Optional, Tuple

_POLICY_ENGINE_DEFAULTS = {
    "max_queue_depth": 64,
    "per_client_queue_limit": 8,
    "max_queued_total": 1024,
    "max_partitions": 64,
    "aging_step_ns": 30_000_000_000,
    "tombstone_ttl_ns": 300_000_000_000,
    "max_deadline_ahead_ns": 600_000_000_000,
}


def _scope_key(*parts: str) -> str:
    """Render a composite scope key exactly as the Go side marshals it.

    The rendering lives with the wire vocabulary it belongs to
    (``gateway.runtime.go_protocol``), so the publication path and every
    reader of the authority's scope caps spell a scope key the same way.
    """
    from gateway.runtime.go_protocol import scope_key

    return scope_key(*parts)


def build_capacity_policy_snapshot(config: Any, *,
                                   overrides: Any = None) -> Dict[str, Any]:
    """Build an immutable Go capacity-policy snapshot from config.

    Reads the validated GatewayConfig's global admission limits and
    renders the exact ``PolicySnapshot`` JSON shape the sidecar's
    ``PreparePolicy`` validates (strict unknown-field rejection, so
    only these keys are emitted). Per-scope cap tables come from
    ``overrides`` (operator-supplied); the config carries only global
    knobs. Durations are integer nanoseconds, matching Go's
    ``time.Duration`` marshaling. Missing queue/aging fields fall back
    to the engine-mirrored defaults above.
    """
    from gateway.physical_capacity_policy import compile_physical_capacity_policy

    compiled = compile_physical_capacity_policy(config)
    config = compiled.config
    get = getattr
    try:
        provider_caps = {
            str(name): int(val)
            for name, val in dict(
                get(config, "provider_limits", {}) or {}).items()
            if str(name) and int(val) > 0
        }
    except (TypeError, ValueError):
        provider_caps = {}
    snap: Dict[str, Any] = {
        "gateway_capacity": int(
            get(config, "max_concurrent_global", 0) or 0),
        "foreground_reserve": int(
            get(config, "foreground_reserve", 0) or 0),
        "max_concurrent_background": int(
            get(config, "max_concurrent_background", 0) or 0),
        "provider_caps": provider_caps,
        "account_caps": dict(compiled.account_caps),
        "model_caps": {},
        "credential_caps": {},
        "target_caps": {},
        "client_caps": dict(compiled.client_caps),
        # The gateway defines no per-provider default: a provider with
        # no explicit provider_limits entry is tracked, not capped.
        # Never substitute the per-model default here (it would cap
        # every provider at the model ceiling).
        "default_provider_cap": 0,
        "default_model_cap": int(
            get(config, "max_concurrent_per_model", 0) or 0),
        "default_credential_cap": int(
            get(config, "max_concurrent_per_credential", 0) or 0),
        "default_client_cap": int(
            get(config, "max_concurrent_per_client", 0) or 0),
        "max_queue_depth": int(
            get(config, "max_queue_size", 0) or 0)
        or _POLICY_ENGINE_DEFAULTS["max_queue_depth"],
        "per_client_queue_limit": int(
            get(config, "max_queued_per_client", 0) or 0)
        or _POLICY_ENGINE_DEFAULTS["per_client_queue_limit"],
        "max_queued_total": _POLICY_ENGINE_DEFAULTS["max_queued_total"],
        "max_partitions": _POLICY_ENGINE_DEFAULTS["max_partitions"],
        "aging_step": _POLICY_ENGINE_DEFAULTS["aging_step_ns"],
        "tombstone_ttl": _POLICY_ENGINE_DEFAULTS["tombstone_ttl_ns"],
        "retry_percent": float(
            get(config, "retry_budget_percent", 0) or 0) or 20.0,
        "retry_min_floor": int(
            get(config, "retry_budget_min_concurrency", 0) or 0) or 3,
        "max_deadline_ahead": int(
            round(float(get(config, "max_queue_wait_seconds", 0) or 0)
                  * 1_000_000_000))
        or _POLICY_ENGINE_DEFAULTS["max_deadline_ahead_ns"],
    }
    if overrides:
        try:
            items = dict(overrides)
        except (TypeError, ValueError):
            items = {}
        for key in ("provider_caps", "account_caps", "model_caps",
                    "credential_caps", "target_caps", "client_caps",
                    "max_concurrent_background",
                    "default_provider_cap", "default_model_cap",
                    "default_credential_cap", "default_client_cap",
                    "max_queued_total",
                    "max_partitions"):
            if key in items and items[key] is not None:
                snap[key] = items[key]
    return snap


_POLICY_SNAPSHOT_MAP_FIELDS = (
    "provider_caps",
    "account_caps",
    "model_caps",
    "credential_caps",
    "target_caps",
    "client_caps",
)

_POLICY_SNAPSHOT_FIELD_ORDER = (
    "gateway_capacity",
    "foreground_reserve",
    "max_concurrent_background",
    "provider_caps",
    "account_caps",
    "model_caps",
    "credential_caps",
    "target_caps",
    "client_caps",
    "default_provider_cap",
    "default_model_cap",
    "default_credential_cap",
    "default_client_cap",
    "max_queue_depth",
    "per_client_queue_limit",
    "max_queued_total",
    "max_partitions",
    "aging_step",
    "tombstone_ttl",
    "retry_percent",
    "retry_min_floor",
    "max_deadline_ahead",
)


def build_intended_go_policy_snapshot(
    config: Any,
    *,
    target_overrides: Mapping[str, Any] | None = None,
    adaptive_target_caps: Mapping[str, Any] | None = None,
    now: float | None = None,
) -> Dict[str, Any]:
    """Compile the complete intended Go capacity-policy image before publication.

    Shared by both ``publish_go_policy_for_generation`` and uncertain-publish
    reconciliation so both compute the exact same policy image and fingerprint.
    """
    snap = build_capacity_policy_snapshot(config)
    now_ts = time.time() if now is None else float(now)
    live_caps: Dict[str, int] = {}
    if isinstance(target_overrides, Mapping):
        for target_id, entry in target_overrides.items():
            try:
                if isinstance(entry, Mapping):
                    if "expires_at" in entry and float(entry.get("expires_at", 0.0)) <= now_ts:
                        continue
                    limit = int(entry.get("limit", entry.get("cap", 0)) or 0)
                else:
                    limit = int(entry or 0)
            except (TypeError, ValueError):
                continue
            if target_id and limit > 0:
                live_caps[str(target_id)] = limit
    if live_caps:
        caps = dict(snap.get("target_caps") or {})
        caps.update(live_caps)
        snap["target_caps"] = caps
    if adaptive_target_caps:
        adaptive_caps = {
            str(target): int(limit)
            for target, limit in dict(adaptive_target_caps).items()
            if str(target) and int(limit) > 0
        }
        caps = dict(snap.get("target_caps") or {})
        caps.update(adaptive_caps)
        snap["target_caps"] = caps
    return snap


def canonical_policy_snapshot_fingerprint(snap: Mapping[str, Any]) -> str:
    """Compute the exact SHA-256 fingerprint matching Go's ``PolicyFingerprint``.

    Matches Go's ``json.Marshal(PolicySnapshot.canonical())`` byte-for-byte:
    exact struct field declaration order, sorted map keys, empty ``{}`` for nil
    maps, and Go-compatible integer formatting for whole-number floats.
    """
    ordered: Dict[str, Any] = {}
    for field in _POLICY_SNAPSHOT_FIELD_ORDER:
        if field in _POLICY_SNAPSHOT_MAP_FIELDS:
            raw_map = snap.get(field)
            if isinstance(raw_map, Mapping):
                ordered[field] = {
                    str(k): int(raw_map[k])
                    for k in sorted(raw_map.keys(), key=str)
                }
            else:
                ordered[field] = {}
        elif field == "retry_percent":
            val = float(snap.get(field, 0.0) or 0.0)
            ordered[field] = int(val) if val.is_integer() else val
        else:
            ordered[field] = int(snap.get(field, 0) or 0)
    raw = json.dumps(ordered, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _serving_go_client() -> Any:
    """Return the shared sidecar client for the serving authority.

    Single seam for the runtime publication path: production resolves
    the socket-domain client, which raises fail-closed when the
    sidecar is unavailable. Tests replace this symbol.
    """
    from gateway.runtime.capacity_registry import shared_go_authority
    return shared_go_authority()


def _go_authority_client() -> Any:
    """The worker-role authority client the runtime serves with.

    The composition creates it once; the runtime hands it to the paths
    that need it. Tests replace this symbol.
    """
    return _serving_go_client()


def _go_operator_authority_client() -> Any:
    """The OPERATOR-role authority client the runtime publishes with.

    The operator role is a different client from the worker role: it
    performs the authority's own mutations and is served on the
    operator socket when the deployment runs one.
    """
    return _operator_go_client()


def _operator_go_client() -> Any:
    """The OPERATOR-role client for the sidecar.

    The authority's own mutations (policy installation, drain, recovery
    reconcile) belong to the operator role, and they are served on the
    operator socket when the deployment runs one. The client routes
    them there; the worker role never performs them.

    Tests replace this symbol, exactly as they replace
    ``_serving_go_client``.
    """
    from gateway.runtime.capacity_registry import (
        shared_go_operator_authority,
    )
    return shared_go_operator_authority()


class OperatorBrokerState(Enum):
    NOT_CONFIGURED = "not_configured"
    READY = "ready"
    UNAVAILABLE = "unavailable"
    MISCONFIGURED = "misconfigured"
    UNAUTHORIZED = "unauthorized"


@dataclass(frozen=True)
class OperatorBrokerResolution:
    state: OperatorBrokerState
    client: Any = None
    reason: str = ""
    authority_snapshot: Optional[Dict[str, Any]] = None
    identity_mode: str = "unknown"


def _operator_broker_client(*, timeout_s: float = 10.0) -> OperatorBrokerResolution:
    """Resolve broker intent and probe it without permitting fallback.

    Direct operator publication is permitted only when the effective
    deployment explicitly selects ``single_identity`` and neither a broker
    nor a separate operator socket is configured. Split identity requires a
    broker. Once a broker is configured, every resolution/probe failure
    remains explicit and callers must fail closed instead of publishing
    directly.
    """
    raw_mode = os.environ.get("LOCUS_OPERATOR_IDENTITY_MODE", "")
    identity_mode = raw_mode.strip().lower()
    if identity_mode not in {"single_identity", "split_identity"}:
        return OperatorBrokerResolution(
            OperatorBrokerState.MISCONFIGURED,
            reason="operator identity mode is missing or invalid",
            identity_mode="unknown")

    path = os.environ.get("LOCUS_OPERATOR_BROKER_SOCKET")
    if path is None or path == "":
        if os.environ.get("LOCUS_CAPACITY_OPERATOR_SOCKET"):
            return OperatorBrokerResolution(
                OperatorBrokerState.MISCONFIGURED,
                reason="separate operator socket requires the operator broker",
                identity_mode=identity_mode)
        if identity_mode == "split_identity":
            return OperatorBrokerResolution(
                OperatorBrokerState.MISCONFIGURED,
                reason="split identity mode requires the operator broker",
                identity_mode=identity_mode)
        return OperatorBrokerResolution(
            OperatorBrokerState.NOT_CONFIGURED,
            identity_mode=identity_mode)
    if not path.strip() or not os.path.isabs(path):
        return OperatorBrokerResolution(
            OperatorBrokerState.MISCONFIGURED, reason="invalid broker socket path",
            identity_mode=identity_mode)
    try:
        from gateway.runtime.operator_broker import OperatorBrokerClient
        client = OperatorBrokerClient(path, timeout_s=timeout_s)
        if not client.configured():
            return OperatorBrokerResolution(
                OperatorBrokerState.MISCONFIGURED,
                reason="configured broker path was rejected",
                identity_mode=identity_mode)
        authority_snapshot = client.authority_snapshot()
        return OperatorBrokerResolution(
            OperatorBrokerState.READY, client,
            authority_snapshot=authority_snapshot,
            identity_mode=identity_mode)
    except PermissionError:
        return OperatorBrokerResolution(
            OperatorBrokerState.UNAUTHORIZED, reason="broker peer was refused",
            identity_mode=identity_mode)
    except (ImportError, TypeError, ValueError):
        return OperatorBrokerResolution(
            OperatorBrokerState.MISCONFIGURED, reason="broker client is misconfigured",
            identity_mode=identity_mode)
    except Exception as exc:
        code = str(getattr(exc, "code", "") or exc)
        if "unauthorized_peer" in code:
            state = OperatorBrokerState.UNAUTHORIZED
        elif "unreadable" in code or "malformed" in code:
            state = OperatorBrokerState.MISCONFIGURED
        else:
            state = OperatorBrokerState.UNAVAILABLE
        return OperatorBrokerResolution(
            state, reason=type(exc).__name__, identity_mode=identity_mode)


def _operator_broker_client_or_none() -> Any:
    """Return the ready broker, direct-mode None, or fail closed.

    Accepting a raw client keeps existing tests' replacement seam simple;
    production resolution always returns the typed outcome above.
    """
    resolution = _operator_broker_client()
    if not isinstance(resolution, OperatorBrokerResolution):
        return resolution
    if resolution.state is OperatorBrokerState.NOT_CONFIGURED:
        return None
    if resolution.state is OperatorBrokerState.READY:
        return resolution.client
    raise RuntimeError("operator broker %s: %s" %
                       (resolution.state.value, resolution.reason))


def _go_policy_required(config: Any) -> bool:
    """Whether this install must publish capacity policy to the sidecar."""
    from gateway.runtime.capacity_authority import go_mode_required
    return go_mode_required(config)


def _restored_reservation_ids(client: Any) -> list:
    """The reservation ids this worker holds as restored liabilities.

    These are the records the startup recovery pass re-inserted into
    the client's liability store: the liabilities this worker owns
    and may therefore claim. Read them through the worker client's
    public snapshot contract so the liability store remains the sole
    state owner.

    Never raises: an unreadable store yields no ids, so no claim is
    made (claiming nothing is always safe).
    """
    ids = []
    try:
        liabilities = client.liability_snapshot()
    except Exception:
        return []
    for liability in liabilities:
        try:
            rid = str((liability or {}).get("reservation_id", "") or "")
        except Exception:
            continue
        if rid and rid not in ids:
            ids.append(rid)
    return ids


def claim_and_reconcile_recovered_reservations(client: Any,
                                               reservation_ids: Any,
                                               ) -> Dict[str, Any]:
    """Complete the two-phase recovery transfer for a recovering worker.

    The operator and the gateway worker are DIFFERENT processes under
    separate service identities. A single Reconcile call cannot both
    approve the recovery and bind the reservation: the operator's
    connection carries the OPERATOR's identity, and binding to it
    would leave the gateway worker unable to perform its
    owner-checked Release or RenewLease.

    So the transfer is two phase:

    1. The WORKER calls ClaimRecovery, proving its identity by its own
       connection.
    2. The OPERATOR calls Reconcile naming the worker's claim; the
       sidecar binds the reservations to the CLAIMED worker.

    This helper performs the WORKER half (the claim) and reports the
    claim id the operator must authorize. It never performs the
    operator half: an operator-only RPC must be issued by the operator
    identity, not by the serving process.

    Returns a content-free report. Never raises.
    """
    report: Dict[str, Any] = {"claimed": 0, "claim_id": "",
                               "reconciled": 0, "error": "",
                               "reservation_ids": []}
    try:
        ids = [str(i) for i in list(reservation_ids or []) if i]
    except Exception:
        report["error"] = "invalid reservation ids"
        return report
    if not ids:
        report["error"] = "no reservation ids"
        return report
    try:
        claim_id = client.claim_recovery(ids)
    except Exception as exc:
        report["error"] = str(getattr(exc, "code", type(exc).__name__))
        return report
    report["claim_id"] = str(claim_id or "")
    report["claimed"] = len(ids)
    # The claimed ids travel with the claim so the OPERATOR half can
    # name exactly the same set. They are opaque reservation
    # identifiers, not request content: the sidecar refuses any id
    # outside the claim, so a wrong set cannot widen the transfer.
    report["reservation_ids"] = ids
    return report


def reconcile_go_target_overrides(client: Any,
                                   overrides: Any) -> Dict[str, Any]:
    """Reconcile recorded operator override intent against the INSTALLED caps.

    Operator target overrides are PROCESS-LOCAL: the record and its TTL
    timers live in the running gateway. A restart loses that state, so
    the question is not "did the override survive?" but "does the
    recorded receipt still describe what the authority enforces?"

    Two honest outcomes:

    - The authority's INSTALLED target caps already match the recorded
      override intent: the override is in force and the receipt is
      truthful.
    - They do not match: the override is NOT in force after the
      restart. The record is DISCARDED through an explicit published
      policy transition, so the recorded receipt can never disagree
      with the actual Go caps.

    The override's TTL is honoured: an expired override is not
    republished and not reported as active.

    Returns a content-free report naming the counts only. Never
    raises.
    """
    report: Dict[str, Any] = {"checked": 0, "in_force": 0,
                              "discarded": 0, "expired": 0}
    try:
        if not isinstance(overrides, dict) or not overrides:
            return report
    except Exception:
        return report
    try:
        now = time.time()
    except Exception:
        now = 0.0
    try:
        # The INSTALLED caps live in the authority's CAPACITY view, not
        # in its health view. Reading them from the health body always
        # yielded nothing, so every override looked unknown and the
        # reconciliation could never prove that a cap was in force.
        detail = dict(client.capacity() or {})
    except Exception:
        detail = {}
    installed = detail.get("installed_target_caps")
    if not isinstance(installed, dict):
        # The authority does not report its installed caps: the
        # override's fate is unknown, so nothing is claimed in force.
        installed = {}
    for target_id, entry in list(overrides.items()):
        try:
            report["checked"] += 1
            if not isinstance(entry, dict):
                report["discarded"] += 1
                continue
            try:
                limit = int(entry.get("limit", 0) or 0)
            except (TypeError, ValueError):
                limit = 0
            try:
                expires_at = float(entry.get("expires_at", 0.0))
            except (TypeError, ValueError):
                expires_at = 0.0
            if limit <= 0 or (expires_at and expires_at <= now):
                # An expired or empty override is not in force.
                report["expired"] += 1
                continue
            try:
                installed_limit = int(installed.get(str(target_id), -1))
            except (TypeError, ValueError):
                installed_limit = -1
            if installed_limit == limit:
                report["in_force"] += 1
            else:
                # The override did NOT survive the restart: the cap the
                # authority enforces is a different one. The record is
                # discarded so the receipt cannot disagree with the
                # installed caps.
                report["discarded"] += 1
        except Exception:
            report["discarded"] += 1
    return report


def publish_go_policy_for_generation(config: Any, generation: int,
                                       target_overrides: Any = None,
                                       adaptive_target_caps: Any = None,
                                       client: Any = None,
                                       operator_client: Any = None) -> dict:
    """Publish the installed config's capacity policy to the sidecar.

    Shared by install (as a required barrier-held effect), operator
    target-override transactions, adaptive planner mutations, and startup.
    ``target_overrides`` layers active operator target caps
    ({target_id: entry with ``limit``/``expires_at``});
    ``adaptive_target_caps`` carries the Python planner's current candidates.
    Both are applied to the config-built snapshot before one atomic Go policy
    transaction. Expired operator entries are never published. Returns the publication receipt naming
    the three distinct identifiers: runtime generation, Go policy
    revision/fingerprint, and authority epoch. Raises on any failure
    (invalid snapshot, sidecar unavailable, CAS conflict, readback
    mismatch) so the caller keeps dispatch blocked or refuses startup.

    ``client`` is the worker-role authority client the caller already
    holds, and ``operator_client`` is the operator-role client that
    performs the publication. The composition creates both once and
    passes them in, so the publication runs on the same clients the
    runtime serves with instead of looking them up.
    """
    from gateway.runtime.capacity_authority import (
        CapacityAuthorityError, UncertainCapacityAuthorityError,
    )
    if client is None:
        client = _serving_go_client()
    # Startup recovery for the durable Python liability journal.
    #
    # ``LOCUS_LIABILITY_LEDGER_PATH`` is written at worker shutdown so
    # an unresolved liability is never visible only in a dying
    # process's memory. Without a startup reader it is a write-only
    # backup and the liability is lost exactly when it matters.
    #
    # The consumer observes each journaled liability through the
    # AUTHENTICATED observation protocol and conservatively RETAINS
    # anything it cannot prove is gone. It never mints a permit, never
    # auto-releases, and never creates a second capacity ledger: the Go
    # WAL stays the authority for physical reservations.
    #
    # The report is RECORDED on the client so readiness can show it:
    # a recovery pass that could not restore or discharge a liability
    # is an incomplete recovery, and an operator must be able to see
    # that. The Go authority's own recovery gate still governs the
    # physical capacity, so an incomplete pass does not by itself
    # block the policy publication.
    try:
        from gateway.runtime.go_liability_journal import (
            recover_liabilities_from_ledger as _recover_liabs,
        )
        report = _recover_liabs(authority=client)
    except Exception:
        report = {"read": 0, "discharged": 0, "retained": 0, "skipped": 0,
                  "errors": 1}
    try:
        client._liability_recovery_report = dict(report)
    except Exception:
        pass
    try:
        snap = build_intended_go_policy_snapshot(
            config,
            target_overrides=target_overrides if isinstance(target_overrides, Mapping) else None,
            adaptive_target_caps=adaptive_target_caps if isinstance(adaptive_target_caps, Mapping) else None,
        )
    except Exception as exc:
        from gateway.runtime.capacity_authority import CapacityAuthorityError
        raise CapacityAuthorityError(
            "go_policy_publication",
            "unreadable operator override layer: %s"
            % type(exc).__name__) from exc
    # THE PUBLICATION PLANE.
    #
    # The sidecar's operator socket authorizes peers by their NUMERIC
    # UNIX UID. Connecting to that socket does NOT change the
    # caller's identity: a serving gateway running as the WORKER
    # account reaches the socket's PATH but is still the worker UID,
    # so the operator socket refuses the publication.
    #
    # That refusal is correct. The serving process must not be able to
    # become the operator. So when a broker is CONFIGURED, the
    # publication is performed by the operator broker -- a separate
    # process running under the operator account -- and the serving
    # gateway submits only the constrained policy request.
    #
        # With no broker configured only an explicit single-identity mode
        # permits direct publication. The sidecar still enforces the caller's
        # numeric operator UID, so configuration cannot grant a missing role.
    try:
        broker = _operator_broker_client_or_none()
    except RuntimeError as exc:
        raise CapacityAuthorityError(
            "operator_broker_unavailable", str(exc)) from exc
    receipt = None
    if broker is not None:
        try:
            receipt = broker.publish_policy(snap)
        except CapacityAuthorityError:
            raise
        except Exception as exc:
            # An UNTYPED failure here is UNCERTAIN, not definitive: the
            # broker/sidecar may have committed the CAS before the
            # failure surfaced. Callers must reconcile, not roll back.
            raise UncertainCapacityAuthorityError(
                "go_policy_publication",
                "operator broker publication outcome uncertain: %s"
                % type(exc).__name__) from exc
    else:
        try:
            receipt = (operator_client
                       or _operator_go_client()).publish_snapshot_policy(snap)
        except CapacityAuthorityError:
            raise
        except Exception as exc:
            # Same uncertainty: the CAS may have committed before the
            # acknowledgment was lost.
            raise UncertainCapacityAuthorityError(
                "go_policy_publication",
                "sidecar publication outcome uncertain: %s"
                % type(exc).__name__) from exc
    try:
        revision = int(receipt.get("policy_revision", 0) or 0)
        fingerprint = receipt.get("fingerprint", "")
        readback = client.snapshot()
        detail = dict(getattr(readback, "detail", {}) or {})
        rb_revision = int(detail.get("policy_revision", -1))
        rb_fingerprint = detail.get("policy_fingerprint", "")
        epoch = int(detail.get("authority_epoch", 0) or 0)
    except (TypeError, ValueError) as exc:
        raise CapacityAuthorityError(
            "go_policy_publication",
            "unreadable publication readback") from exc
    if not fingerprint or rb_revision != revision or rb_fingerprint != fingerprint:
        raise CapacityAuthorityError(
            "go_policy_publication",
            "installed policy readback mismatch: published r%s fp=%s, "
            "sidecar reports r%s fp=%s"
            % (revision, fingerprint, rb_revision, rb_fingerprint))
    return {"runtime_generation": int(generation),
            "policy_revision": revision,
            "fingerprint": fingerprint,
            "dropped": int(receipt.get("dropped", 0) or 0),
            "authority_epoch": epoch}
