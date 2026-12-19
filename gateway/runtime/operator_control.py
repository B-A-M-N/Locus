"""Operator control socket wiring for a running gateway server."""

from __future__ import annotations

import os
import threading
import time
from typing import Any, Callable

from gateway.admission import gateway_drain_provenance, is_gateway_draining
from gateway.control.human_operator import (
    HumanOperatorControlServer,
    OPERATOR_CONTROL_SOCKET_ENV,
    policy_from_environment,
)
from gateway.router.target_identity import (
    parse_target_identity,
    serialize_target_identity,
)
from gateway.runtime.capacity_report import (
    authority_client,
    capacity_report,
    controllers as capacity_controllers,
)
from gateway.runtime.capacity_authority import configured_default_mode
from gateway.runtime.operator_status import (
    credential_status_projection, shadow_comparison_status,
)

def capacity_authority_section(handler: Any, runtime_generation: Any,
                                serving_runtime: Any = None) -> dict:
    """Authenticated serving-authority identity for operator decisions.

    The gateway is the source of truth: mode comes from the serving
    configuration (never the caller's environment), and the Go block
    names the installed policy receipt plus best-effort live sidecar
    state. Live readback never fails this function: an unreachable
    sidecar is reported as unavailable, and mutations fail closed on
    that basis. Read-only: no state changes, no barrier effects.
    """
    application = getattr(
        getattr(handler, "server", None), "application", None)
    if serving_runtime is not None:
        runtime = serving_runtime
    elif application is not None:
        runtime = getattr(application, "runtime", None)
    else:
        runtime = getattr(handler, "runtime", None)
    if application is not None and runtime is None:
        # An attached application is the serving authority. A missing runtime
        # cannot authorize a stale handler's config or sidecar receipt.
        return {"mode": "unknown", "runtime_generation": runtime_generation,
                "go": None}
    generation = getattr(runtime, "generation", None)
    config = (getattr(generation, "config", None)
              if generation is not None else getattr(handler, "config", None))
    try:
        mode = (getattr(generation, "capacity_mode", "")
                or configured_default_mode(config))
    except Exception:
        mode = "unknown"
    section: dict = {"mode": mode, "runtime_generation": runtime_generation,
                     "go": None}
    if mode != "go":
        return section
    receipt = None
    try:
        receipt = getattr(runtime, "_go_policy_receipt", None)
    except Exception:
        receipt = None
    live: dict = {"unavailable": "no live sidecar readback yet"}
    try:
        client = _authority_client(handler, runtime=runtime)
        if client is None:
            raise RuntimeError("no authority client")
        detail = dict(getattr(client.snapshot(), "detail", None) or {})
        live = {
            "authority_instance_id": detail.get("authority_instance_id"),
            "authority_epoch": detail.get("authority_epoch"),
            "policy_revision": detail.get("policy_revision"),
            "policy_fingerprint": detail.get("policy_fingerprint"),
            "recovery_pending": detail.get("recovery_pending"),
            "draining": detail.get("draining"),
            "active": detail.get("active"),
            "queued": detail.get("queued"),
            "retained": detail.get("retained"),
            "uncertain": detail.get("uncertain"),
        }
    except Exception as exc:
        code = getattr(exc, "code", type(exc).__name__)
        live = {"unavailable": str(code)}
    section["go"] = {"receipt": dict(receipt) if isinstance(receipt, dict)
                     else None, "live": live,
                     "target_overrides": _go_override_display(
                         handler, runtime=runtime)}
    return section


def operator_broker_status_section(authority_mode: str) -> dict:
    """Sanitized broker authorization evidence for authenticated status.

    Resolution is performed by the gateway process from its own effective
    deployment configuration. The CLI never selects a broker or supplies its
    socket path. A short read-only probe keeps status bounded when a broker is
    unavailable.
    """
    if authority_mode in {"python", "shadow"}:
        return {"state": "not_selected", "required": False,
                "authorized": None}
    if authority_mode != "go":
        return {"state": "unknown", "required": None,
                "authorized": None, "identity_mode": "unknown"}
    try:
        from gateway.runtime.composition_go import _operator_broker_client
        resolution = _operator_broker_client(timeout_s=1.0)
    except Exception as exc:
        return {"state": "unavailable", "required": True,
                "authorized": False,
                "identity_mode": "unknown",
                "reason_code": type(exc).__name__[:64]}
    state = getattr(getattr(resolution, "state", None), "value", "unknown")
    identity_mode = getattr(resolution, "identity_mode", "unknown")
    if identity_mode not in {"single_identity", "split_identity"}:
        identity_mode = "unknown"
    required = state != "not_configured"
    result = {"state": str(state)[:32], "required": required,
              "identity_mode": identity_mode,
              "authorized": True if state == "ready" else
              False if required else None}
    if state == "ready":
        snapshot = getattr(resolution, "authority_snapshot", None)
        authority = snapshot.get("authority") if isinstance(snapshot, dict) else None
        if isinstance(authority, dict):
            instance_id = authority.get("authority_instance_id")
            epoch = authority.get("authority_epoch")
            if (isinstance(instance_id, str) and instance_id
                    and isinstance(epoch, int) and not isinstance(epoch, bool)
                    and epoch > 0):
                result["authority_instance_id"] = instance_id[:128]
                result["authority_epoch"] = epoch
            else:
                result.update(state="misconfigured", authorized=False,
                              reason_code="invalid_authority_identity")
        else:
            result.update(state="misconfigured", authorized=False,
                          reason_code="missing_authority_identity")
    elif state not in {"not_configured", "not_selected"}:
        result["reason_code"] = str(state)[:64]
    return result


def _authority_client(handler: Any, runtime: Any = None) -> Any:
    """The worker-role authority client the runtime serves with.

    The client lookup lives with the capacity report, which is the
    reader that owns it; this name stays for the control plane's own
    call sites.
    """
    return authority_client(handler, runtime=runtime)


def _operator_authority_client(handler: Any, runtime: Any = None) -> Any:
    """The OPERATOR-role authority client the runtime carries.

    The drain and the recovery reconcile are operator-role operations:
    they are performed under the operator identity, through the broker
    when one is configured.
    """
    if runtime is None:
        application = getattr(
            getattr(handler, "server", None), "application", None)
        runtime = (getattr(application, "runtime", None)
                   if application is not None
                   else getattr(handler, "runtime", None))
    return getattr(runtime, "go_operator_client", None)


def _durable_capacity_audit(handler: Any, application: Any, target: str,
                            detail: dict, *, phase: str) -> bool:
    """Record capacity intent/outcome against its serving runtime.

    An attached application with no runtime is unavailable, not a cue to
    inspect handler mirrors. Application-less legacy fixtures may still use
    the handler's runtime or audit sink.
    """
    if application is not None:
        runtime = getattr(application, "runtime", None)
        if runtime is None:
            return False
    else:
        runtime = getattr(handler, "runtime", None)
    audit = (getattr(runtime, "audit_log", None)
             if runtime is not None else
             getattr(handler, "operational_audit_log", None))
    if audit is None:
        return False
    try:
        safe_detail = {
            k: v for k, v in detail.items()
            if k in {"operation", "generation", "limit", "ttl_seconds",
                     "reason", "frozen", "controller_count", "outcomes"}
        }
        outcomes = safe_detail.get("outcomes")
        if isinstance(outcomes, dict):
            safe_detail["outcomes"] = {
                str(name)[:96]: ("success" if value is True else
                                 str(value)[:64])
                for name, value in list(outcomes.items())[:64]
            }
        audit.record(
            "capacity.operator_" + phase, actor="local_operator",
            target=str(target or "")[:256], detail=safe_detail,
        )
        return True
    except Exception:
        return False


def _go_operator_mutation(client: Any, draining: bool) -> dict:
    """Perform one OPERATOR-role mutation, through the broker when set.

    The operator socket authorizes peers by their numeric UID, so a
    serving gateway running as the WORKER account is refused there.
    When an operator broker is CONFIGURED it performs the mutation
    under the operator identity; otherwise the serving process
    performs it directly, which is correct only in the single-identity
    layout.

    The broker is the SAME owner for every operator mutation, so
    there is one publication path, not one per operation.
    """
    from gateway.runtime.composition_go import _operator_broker_client_or_none
    broker = _operator_broker_client_or_none()
    if broker is None:
        return client.set_drain(bool(draining))
    return broker.set_drain(bool(draining))


def go_drain_effect(enabled: bool, client: Any) -> dict:
    """Drain the serving sidecar and read back its admission state.

    Gateway-brokered operator mutation: the CLI never selects a
    sidecar instance itself. Returns the receipt naming the exact
    authority (instance, epoch, policy revision/fingerprint) and its
    post-mutation drain state. Raises on any fault or unconfirmed
    state; the caller latches partial failure and keeps dispatch
    blocked.

    The drain is an OPERATOR-role operation, so under separate service
    identities it is performed by the operator broker -- the same
    path the capacity publication uses. A worker identity cannot
    drain the sidecar, and it must not be able to.
    """
    if client is None:
        raise RuntimeError("no operator authority client")
    body = _go_operator_mutation(client, bool(enabled))
    if not isinstance(body, dict):
        raise RuntimeError("go authority returned an unreadable drain receipt")
    detail = dict(getattr(client.snapshot(), "detail", None) or {})
    draining = detail.get("draining", detail.get("drain"))
    if draining is not bool(enabled):
        raise RuntimeError(
            "go authority did not confirm the requested admission state")
    return {
        "accepted": True,
        "draining": bool(enabled),
        "authority_instance_id": detail.get("authority_instance_id"),
        "authority_epoch": detail.get("authority_epoch"),
        "policy_revision": detail.get("policy_revision"),
        "policy_fingerprint": detail.get("policy_fingerprint"),
        "set_drain": {k: body.get(k) for k in ("draining",) if k in body},
    }


def _canonical_target_id(target_key: str) -> str:
    """Normalize an operator target key to the enforced TargetCaps key.

    The sidecar enforces ``TargetCaps`` by the canonical serialized
    dispatch identity; the operator may supply an equivalent textual
    form. Parse-then-serialize guarantees the override lands on the
    exact key the admission path checks. Raises ValueError when the
    key is not a pinned executable target identity.
    """
    return serialize_target_identity(
        parse_target_identity(str(target_key or "")))


def prune_expired_go_overrides(record: Any, now: float) -> list:
    """Drop expired entries from a Go override record. Returns dropped ids.

    Pure record hygiene (no sidecar contact): callers publish the
    pruned record separately. Undecodable entries are kept (fail-closed:
    an entry the gateway cannot read must not silently stop enforcing).
    """
    dropped = []
    if not isinstance(record, dict):
        return dropped
    for target_id in list(record.keys()):
        try:
            entry = record.get(target_id)
            if isinstance(entry, dict) and float(
                    entry.get("expires_at", 0.0)) > float(now):
                continue
            if isinstance(entry, dict):
                record.pop(target_id, None)
                dropped.append(target_id)
        except (TypeError, ValueError, AttributeError):
            continue
    return dropped


def _spawn_daemon_timer(delay: float, fn, args=()) -> Any:
    """Seam for TTL sweeper timers (tests capture instead of firing)."""
    timer = threading.Timer(max(0.0, float(delay or 0.0)), fn, args)
    timer.daemon = True
    timer.start()
    return timer


def _go_override_display(handler: Any, runtime: Any = None) -> dict:
    """Applied Go target overrides for status display (best-effort).

    Read-only projection of the operator record: expired entries are
    shown with non-positive remaining time instead of hidden, so an
    overdue sweeper is observable rather than silent.
    """
    try:
        now = time.time()
    except Exception:
        now = 0.0
    out = {}
    try:
        if runtime is None:
            application = getattr(
                getattr(handler, "server", None), "application", None)
            runtime = (getattr(application, "runtime", None)
                       if application is not None
                       else getattr(handler, "runtime", None))
        record = getattr(runtime, "_go_target_overrides", None)
        items = list(record.items()) if isinstance(record, dict) else []
    except Exception:
        return out
    for target_id, entry in items:
        try:
            if not isinstance(entry, dict):
                continue
            expires_at = float(entry.get("expires_at", 0.0))
            out[str(target_id)] = {
                "limit": int(entry.get("limit", 0) or 0),
                "target_key": str(entry.get("target_key", "") or "")[:256],
                "model": str(entry.get("model", "") or "")[:128],
                "reason": str(entry.get("reason", "") or "")[:256],
                "expires_in_seconds": round(expires_at - now, 3),
            }
        except (TypeError, ValueError, AttributeError):
            continue
    return out


def start_operator_control(config: Any, handler: Any, server: Any,
                           stop_receipt: Callable[..., dict]) -> Any:
    """Start the authenticated Unix control plane when configured.

    The callbacks close over the active HTTP server and handler class so
    control operations always act on the currently published runtime.
    Returns the started control server, or ``None`` when disabled.
    """
    control_token = (getattr(config, "status_api_key", "") or "").strip()
    if not control_token:
        print("Control: disabled (LOCUS_STATUS_API_KEY is not set)")
        return None
    if getattr(handler, "_runtime_publication_lock", None) is None:
        handler._runtime_publication_lock = threading.RLock()

    from gateway.control.handlers import ControlHandlers, default_socket_path
    from gateway.control.server import ControlError, ControlServer
    from gateway.runtime.capacity_overrides import (
        persist_operator_overrides as persist_operator_overrides,
    )

    def serving_runtime():
        application = getattr(server, "application", None)
        if application is not None:
            return getattr(application, "runtime", None)
        return getattr(handler, "runtime", None)

    def controllers():
        # The live admission controllers, read by the owner that also
        # assembles the capacity report, so the control plane and the
        # report read the same controllers under the same lock.
        return capacity_controllers(handler, runtime=serving_runtime())

    def active_generation():
        runtime = serving_runtime()
        generation = getattr(runtime, "generation", None)
        if generation is None:
            generation = getattr(getattr(server, "application", None), "generation", None)
        try:
            return int(getattr(generation, "generation"))
        except (AttributeError, TypeError, ValueError):
            return None

    def check_generation(expected_generation):
        current = active_generation()
        try:
            expected = int(expected_generation)
        except (TypeError, ValueError):
            raise ControlError("bad_request", "expected_generation is required")
        if current is None:
            raise ControlError("unavailable", "runtime generation is unavailable")
        if expected != current:
            raise ControlError("generation_changed", "runtime generation changed; read status and retry")
        return current

    def snapshot(controller):
        try:
            status = controller.get_status()
        except Exception as exc:
            return {"error": type(exc).__name__}
        return {
            "draining": bool(status.get("draining", False)),
            "shutting_down": bool(status.get("shutting_down", False)),
            "health_state": status.get("health_state", "unknown"),
            "availability_state": status.get("availability_state", "unknown"),
            "active_upstream": status.get("active_upstream"),
            "queued": status.get("queued"),
            "capacity_mutation_authority": status.get("capacity_mutation_authority", "unknown"),
            "adaptive_frozen": status.get("adaptive_frozen", False),
            "model_capacity": status.get("model_capacity", {}),
            "target_capacity_overrides": status.get("target_capacity_overrides", []),
            "capacity_operator_audit": status.get("capacity_operator_audit", []),
        }

    def durable_capacity_audit(action, target, detail, *, phase):
        application = getattr(server, "application", None)
        return _durable_capacity_audit(
            handler, application, target, detail, phase=phase)

    def status(qualification_baseline=None):
        with getattr(handler, "_runtime_publication_lock", threading.RLock()):
            runtime = serving_runtime()
            generation = getattr(runtime, "generation", None)
            application = getattr(server, "application", None)
            if generation is None and application is not None:
                generation = getattr(application, "generation", None)
            runtime_generation = active_generation()
            if generation is not None:
                active_controllers = dict(
                    getattr(generation, "controllers", None) or {})
            elif application is not None:
                active_controllers = {}
            else:
                active_controllers = dict(
                    getattr(handler, "admission_controllers", None) or {})
        receipt = dict(getattr(handler, "deployment_receipt", None) or {})
        started = receipt.get("startup_time") or time.time()
        try:
            uptime = max(0.0, time.time() - float(started))
        except (TypeError, ValueError):
            uptime = 0.0
        if generation is None:
            transport_policy = {"available": False}
        else:
            transport_policy = {
                "connection_reuse_enabled_globally": bool(getattr(
                    generation, "transport_allow_connection_reuse", False)),
                "connection_reuse_providers": list(getattr(
                    generation, "transport_connection_reuse_providers", ())
                    or ()),
            }
        from gateway.security.identity import client_identity_snapshot
        try:
            drain_provenance = gateway_drain_provenance()
        except Exception:
            drain_provenance = None
        generation_config = getattr(generation, "config", None)
        identity_controllers = active_controllers
        if generation is None and application is None:
            generation_config = getattr(handler, "config", config)
        from gateway.runtime.server import runtime_capacity_snapshot
        try:
            global_draining = bool(is_gateway_draining())
        except Exception:
            global_draining = None
        capacity_authority = capacity_authority_section(
            handler, runtime_generation, serving_runtime=runtime)
        shadow_comparison = shadow_comparison_status(
            capacity_authority.get("mode"),
            qualification_baseline=qualification_baseline)
        return {
            "deployment_receipt": receipt,
            "runtime_generation": runtime_generation,
            "capacity_authority": capacity_authority,
            "shadow_comparison": shadow_comparison,
            "operator_broker": operator_broker_status_section(
                str(capacity_authority.get("mode") or "unknown")),
            "security": {
                "profile": str(getattr(
                    generation_config, "security_profile", "unknown") or "unknown"),
                "client_identity_mode": str(getattr(
                    generation_config, "client_identity_mode", "unknown") or "unknown"),
                "client_key_mode": str(getattr(
                    generation_config, "client_key_mode", "unknown") or "unknown"),
                "legacy_credential_passthrough": bool(getattr(
                    generation_config,
                    "allow_legacy_credential_passthrough", False)),
            },
            "global_admission_draining": global_draining,
            "global_admission_drain_provenance": drain_provenance,
            "uptime_seconds": round(uptime, 3),
            "upstream_transport_policy": transport_policy,
            "client_identity": client_identity_snapshot(
                generation_config, identity_controllers),
            "runtime_capacity": runtime_capacity_snapshot(
                server, active_controllers),
            "controllers": {
                name: snapshot(controller)
                for name, controller in active_controllers.items()
            },
        }

    def credential_list():
        with getattr(handler, "_runtime_publication_lock", threading.RLock()):
            runtime = serving_runtime()
            generation = getattr(runtime, "generation", None)
            if generation is None:
                generation = getattr(
                    getattr(server, "application", None), "generation", None)
            manager = getattr(generation, "credential_manager", None)
            if manager is None and runtime is None:
                manager = getattr(handler, "credential_manager", None)
        if manager is None:
            return {"available": False, "credentials": [], "total": 0,
                    "truncated": False,
                    "message": "Managed credential storage is not configured."}
        snapshot = manager.status()
        try:
            return credential_status_projection(snapshot)
        except ValueError as exc:
            raise ControlError("unavailable", str(exc)) from exc

    # -- drain + adaptive freeze: ONE owner ---------------------------------
    #
    # The drain path and the freeze path used to be closures here. They
    # are now gateway.runtime.drain_coordinator.DrainCoordinator, which
    # owns BOTH orchestration sequences (global flag, published routes,
    # Go sidecar fan-out with read-back, partial-success arithmetic,
    # durable intent/outcome audit); these thin delegators keep the
    # control-plane command surface unchanged.

    from gateway.runtime.drain_coordinator import DrainCoordinator
    drain_owner = DrainCoordinator(
        handler,
        active_generation=active_generation,
        check_generation=check_generation,
        controller_snapshot=snapshot,
        published_controllers=controllers,
        durable_audit=durable_capacity_audit,
        publication_lock=getattr(
            handler, "_runtime_publication_lock", threading.RLock()))

    def set_draining(enabled: bool, *, reason_code: str = "",
                     operator_action_id: str = ""):
        return drain_owner.set_draining(
            enabled, reason_code=reason_code,
            operator_action_id=operator_action_id)

    def capacity_freeze(frozen: bool, reason: str, expected_generation):
        return drain_owner.capacity_freeze(frozen, reason, expected_generation)

    # -- recovery reconcile: ONE owner --------------------------------------
    #
    # The operator half of the recovery ownership transfer was a closure
    # here; it is now gateway.runtime.recovery_control.
    # RecoveryControlOperations, which owns the reconcile transaction
    # (the worker's own startup claim, the operator identity channel,
    # broker relay, and the honest no-claim report). Thin delegator;
    # command surface unchanged.

    from gateway.runtime.recovery_control import RecoveryControlOperations
    recovery_owner = RecoveryControlOperations(
        handler,
        check_generation=check_generation,
        durable_audit=durable_capacity_audit,
        runtime=serving_runtime())

    def capacity_reconcile(expected_generation):
        return recovery_owner.reconcile(expected_generation)

    def capacity_inspect():
        """The per-provider-target capacity report (READ-ONLY).

        The inspector is a projection: it reads the admission
        controllers' own capacity facts and the authority's capacity
        view, and it decides nothing. It never mutates a limit, never
        publishes policy, and never contacts the provider.

        The report is assembled by ``gateway.runtime.capacity_report``,
        the same owner the operator UI reads, so both surfaces report
        the same limits from the same read.
        """
        return capacity_report(handler, runtime=serving_runtime())

    def target_controller(target_key: str):
        try:
            identity = parse_target_identity(target_key)
        except ValueError as exc:
            raise ControlError("bad_request", "target_key must be a pinned executable target identity") from exc
        controller = controllers().get(identity.environment)
        if controller is None:
            raise ControlError("unknown_route", "target environment has no admission controller")
        return controller

    # -- Go override transactions: ONE owner --------------------------------
    #
    # The set path, clear path, TTL sweeper, timers, durable persistence
    # and rollback used to be closures here, all capturing the same
    # mutable state. They are now ONE transactional owner
    # (gateway.runtime.go_override_lifecycle.GoOverrideLifecycle) with
    # explicit transaction states; these thin delegators keep the
    # control-plane command surface unchanged. The publication lock is
    # the SAME lock every other runtime mutation takes.

    from gateway.runtime.go_override_lifecycle import GoOverrideLifecycle
    go_override_owner = GoOverrideLifecycle(
        handler,
        check_generation=check_generation,
        target_controller=target_controller,
        durable_audit=durable_capacity_audit,
        active_generation=active_generation,
        publication_lock=getattr(
            handler, "_runtime_publication_lock", threading.RLock()),
        runtime=serving_runtime())
    # Register the owner with the runtime so the install-time publication
    # (GenerationPublicationCoordinator) can retire RECONCILE_REQUIRED
    # markers through it after its VERIFIED readback -- the settling event
    # the transaction contract names. Without registration the markers
    # would stay pending forever (their only retire path is unwired).
    try:
        _runtime = serving_runtime()
        if _runtime is not None:
            _runtime._go_override_lifecycle = go_override_owner
    except Exception:
        pass

    def capacity_override(target_key: str, model: str, limit: int,
                          ttl_seconds: float, reason: str, expected_generation):
        return go_override_owner.set_override(
            target_key, model, limit, ttl_seconds, reason, expected_generation)

    def capacity_override_clear(target_key: str, reason: str,
                                expected_generation):
        return go_override_owner.clear_override(
            target_key, reason, expected_generation)

    def expire_go_override(target_id: str) -> None:
        go_override_owner.expire(target_id)

    def cancel_go_override_timer(target_id: str) -> None:
        go_override_owner.cancel_timer(target_id)

    stop_requested = threading.Event()
    shutdown_signal = threading.Event()

    def stop(grace_s):
        # The shutdown sequence has its own owner; the control plane
        # does not reach into the transport module to stop the gateway.
        from gateway.runtime.lifecycle_shutdown import shutdown_runtime
        try:
            grace = max(0.0, float(grace_s))
        except (TypeError, ValueError):
            grace = 30.0
        if stop_requested.is_set():
            return stop_receipt(True, False, grace)
        stop_requested.set()
        live_runtime = serving_runtime()
        if live_runtime is not None:
            existing = getattr(live_runtime, "shutdown_signal", None)
            if isinstance(existing, threading.Event):
                cancel_signal = existing
            else:
                try:
                    live_runtime.shutdown_signal = shutdown_signal
                except Exception:
                    pass
                cancel_signal = shutdown_signal
        else:
            cancel_signal = shutdown_signal
        try:
            drained = bool(shutdown_runtime(
                server,
                timeout=grace,
                controllers=list(controllers().values()),
                runtime=live_runtime,
                cancel_event=cancel_signal,
            ))
        except Exception:
            drained = False
        return stop_receipt(False, drained, grace)

    try:
        from gateway.credentials.route_state import sync_known_environments
        from gateway.credentials.resolution import MANAGED_ONLY_ENVIRONMENTS
        known_routes = set(controllers()) | set(MANAGED_ONLY_ENVIRONMENTS)
        provider_primary = (getattr(config, "provider_id", "") or "").strip()
        if provider_primary:
            known_routes.add(provider_primary)
        sync_known_environments(known_routes)
    except Exception:
        pass

    control_server = ControlServer(
        default_socket_path(), control_token, ControlHandlers(
            status_fn=status,
            drain_fn=lambda **kwargs: set_draining(True, **kwargs),
            undrain_fn=lambda **kwargs: set_draining(False, **kwargs),
            stop_fn=stop,
        capacity_freeze_fn=capacity_freeze,
        capacity_override_fn=capacity_override,
        capacity_override_clear_fn=capacity_override_clear,
        capacity_reconcile_fn=capacity_reconcile,
        capacity_inspect_fn=capacity_inspect,
        credential_list_fn=credential_list,
        ), process_identity_fn=lambda: {
            "release_id": (getattr(handler, "deployment_receipt", None) or {}).get("release_id"),
            "code_identity": (getattr(handler, "deployment_receipt", None) or {}).get("code_identity"),
            "deployed_commit": (getattr(handler, "deployment_receipt", None) or {}).get("deployed_commit"),
        })
    try:
        bound = control_server.start()
    except ControlError as exc:
        raise RuntimeError(
            "unable to start operator control socket "
            f"({exc.code}: {exc.detail})") from exc
    print(f"Control: {bound}")

    # Optional narrowly scoped human-operator peercred socket (LOC-R19-03).
    human_sock_path = (os.environ.get(OPERATOR_CONTROL_SOCKET_ENV) or "").strip()
    if human_sock_path:
        try:
            human_policy = policy_from_environment()
        except ValueError as exc:
            control_server.stop()
            raise RuntimeError(
                f"invalid human-operator control policy: {exc}"
            ) from exc
        if human_policy.allowed_uids or human_policy.allowed_group:
            def _human_operator_audit(event: str, peer: Any, command: str, ok: bool, action_id: str | None = None) -> None:
                audit_log = _active_audit_log()
                if audit_log is None:
                    return
                record: dict[str, Any] = {
                    "event": f"human_operator_{event}",
                    "operator_peer_uid": getattr(peer, "uid", None),
                    "operator_peer_gid": getattr(peer, "gid", None),
                    "operator_peer_pid": getattr(peer, "pid", None),
                    "command": command,
                    "ok": bool(ok),
                }
                if action_id:
                    record["operator_action_id"] = action_id
                try:
                    audit_log.write_event(record)
                except Exception:
                    pass

            human_server = HumanOperatorControlServer(
                human_sock_path,
                control_server,
                human_policy,
                audit_fn=_human_operator_audit,
            )
            try:
                human_bound = human_server.start()
            except ControlError as exc:
                control_server.stop()
                raise RuntimeError(
                    "unable to start human-operator control socket "
                    f"({exc.code}: {exc.detail})"
                ) from exc
            control_server.attach_companion(human_server)
            print(f"Human-Operator Control: {human_bound}")

    return control_server
