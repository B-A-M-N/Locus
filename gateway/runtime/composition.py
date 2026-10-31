"""gateway.runtime.composition — authoritative runtime construction.

Builds one validated RuntimeGeneration from configuration before it is
published. A valid GatewayConfig alone never implies executable bindings.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

from gateway.runtime.context import (
    RuntimeGeneration,
    discard_candidate_handles,
    discard_generation,
)


@dataclass
class Runtime:
    """Live gateway runtime: active generation plus install lock."""

    generation: RuntimeGeneration
    manager: Any = None
    audit_log: Any = None
    _lock: Any = field(default_factory=threading.Lock, repr=False)

    @property
    def config(self) -> Any:
        return self.generation.config

    def prepare_generation(self, candidate: Any, source: str = "") -> RuntimeGeneration:
        """Validate candidate and build components without publishing."""
        prepared = build_generation(
            candidate,
            generation_number=self.generation.generation + 1,
            source=source or "reload",
            previous=self.generation,
            base_generation=self.generation.generation,
        )
        return prepared

    def install_generation(self, prepared: RuntimeGeneration,
                           expected: int | None = None) -> RuntimeGeneration:
        """Atomically publish a prepared generation.

        The ONLY publication API: the manager transaction and the runtime
        reference swap happen under one installation lock, so the manager
        and the runtime can never publish independently (no mixed
        generations). ``expected`` is the caller's precondition on the
        active generation: a mismatch raises :class:`GenerationConflict`
        and installs nothing. The authoritative generation number comes
        from the manager transaction; the prepared bindings are re-stamped
        with it before publication. Every rejection path (precondition or
        stale-base conflict, manager validation failure) disposes the
        unpublished candidate's solely-owned handles and leaves the
        installed generation -- including its accounting policy --
        unchanged. Old-generation resources are NOT closed here:
        in-flight requests hold their own references (pinned
        generation) and drain naturally.
        """
        from dataclasses import replace as _replace

        from gateway.config import GenerationConflict

        with self._lock:
            if (expected is not None
                    and expected != self.generation.generation):
                # Stale precondition: the unpublished candidate is
                # disposed (its solely-owned handles roll back) and
                # nothing is installed.
                discard_generation(prepared, self.generation)
                raise GenerationConflict(
                    expected, self.generation.generation)
            base = getattr(prepared, "base_generation", None)
            if base is not None and base != self.generation.generation:
                # Prepared against an older active generation (concurrent
                # reload won the race): reject rather than publish stale
                # derived bindings. Generations built without a recorded
                # base (initial startup, tests) skip this check. The
                # loser is disposed; the winner keeps everything.
                discard_generation(prepared, self.generation)
                raise GenerationConflict(base, self.generation.generation)
            if self.manager is not None:
                # Supported manager transaction (owns its lock, counter,
                # and validation): never assign manager internals directly.
                try:
                    installed_number = self.manager.install(
                        prepared.config,
                        source=prepared.source or "reload",
                        expected_generation=expected,
                    )
                except Exception:
                    # Validation/conflict: the candidate is rejected, so
                    # dispose its solely-owned handles; the installed
                    # generation and its accounting policy are unchanged.
                    discard_generation(prepared, self.generation)
                    raise
                # The manager seals its own stamped copy on install. Adopt
                # that object (not the unstamped prepared copy) so the
                # generation, the manager snapshot, and every handler
                # attribute mirrored from the generation share ONE
                # authoritative config object. It is field-equal to the
                # prepared copy the components were built from (freeze is
                # deterministic; only the installed generation stamp is
                # added), so no binding observes a different policy.
                installed_config = self.manager.snapshot.config
                published = _replace(
                    prepared, generation=installed_number,
                    config=installed_config)
            else:
                published = _replace(
                    prepared,
                    generation=self.generation.generation + 1,
                )
            self.generation = published
        # The candidate passed validation (health snapshot included):
        # now adopt its durable exclusions into the live registry.
        # Post-publication by design -- a rejected candidate never
        # reaches this point, so preparation cannot pollute live
        # state. Load failures here are recorded on the registry for
        # readiness; there is no validated prior state to roll back
        # to, so installation itself is not unwound.
        try:
            from gateway.credentials.health import (
                activate_credential_health)
            activate_credential_health()
        except Exception:
            pass
        # Publish the administrable route set for the installed
        # generation: a reload that adds an environment makes it
        # administrable (and dispatchable); a reload that removes one
        # retires it so no stale binding stays executable. Disabled
        # states carry forward for retained routes; see
        # sync_known_environments for removal semantics.
        try:
            from gateway.credentials import route_state as _route_state
            from gateway.credentials.resolution import (
                MANAGED_ONLY_ENVIRONMENTS)
            _controllers = (
                getattr(published, "controllers", None) or {})
            _known_routes = set(_controllers.keys()) | set(
                MANAGED_ONLY_ENVIRONMENTS)
            _provider_primary = (
                getattr(getattr(published, "config", None),
                        "provider_id", "") or "").strip()
            if _provider_primary:
                _known_routes.add(_provider_primary)
            _route_state.sync_known_environments(_known_routes)
        except Exception:
            pass
        return self.generation


#: Settings that CANNOT be hot-reloaded: they bind the listener socket or
#: size the worker topology at startup. A reload changing any of these is
#: rejected with a typed 400 naming them; the operator must restart.
RESTART_REQUIRED_FIELDS = (
    "bind",
    "port",
    "max_inbound_connections",
    "request_header_timeout",
    "log_file",
)


def restart_required_changes(old: Any, new: Any) -> list:
    """Field names in RESTART_REQUIRED_FIELDS whose values differ."""
    return [
        name for name in RESTART_REQUIRED_FIELDS
        if getattr(old, name, None) != getattr(new, name, None)
    ]


def rebuild_runtime_bindings(config: Any, *, previous: Any = None) -> dict:
    """Build every reloadable runtime binding for ``config``.

    Compilation stage: declarative configuration -> executable components
    (environment table, admission controllers, principal resolver, provider
    adapter bindings). Builds everything WITHOUT publishing: on any
    failure nothing is installed and the caller keeps the previous
    generation active. Durable services (credential store, ledger) are
    reused from ``previous``, never recreated.

    The shared admission budget (when the deployment opts into one
    gateway-wide budget) is inherited from the previous controllers so a
    reload never resets global concurrency accounting.
    """
    from gateway.config import freeze_config, resolve_environments
    from gateway.runtime.composition_helpers import (
        build_controllers_for_config,
        shared_admission_policy_config,
    )

    # Same installed-copy discipline as build_generation: compile from
    # an immutable policy snapshot so a later mutation of the source
    # config cannot retarget already-built bindings.
    config = freeze_config(config)
    shared_budget = None
    prev_controllers: dict = {}
    if previous is not None:
        prev_controllers = (
            getattr(previous, "controllers", None)
            or getattr(previous, "admission_controllers", None)
            or {}
        )
        for controller in prev_controllers.values():
            candidate = getattr(controller, "shared_budget", None)
            if candidate is not None:
                shared_budget = candidate
                break
    if shared_budget is None and _shared_admission_requested(config):
        from gateway.admission import SharedAdmissionBudget

        shared_budget = SharedAdmissionBudget.from_config(
            shared_admission_policy_config(config))
    controllers = build_controllers_for_config(config)
    if shared_budget is not None:
        # Same retained-budget discipline as build_generation: a new
        # policy view shares the live counters without mutating the
        # active budget, so a rejected candidate rolls back cleanly.
        shared_budget = shared_budget.with_policy(
            shared_admission_policy_config(config))
        for name, controller in controllers.items():
            controller.shared_budget = shared_budget
            shared_budget.register_controller(controller)
            controller.account = controller.account or name

    principal_resolver = _build_principal_resolver(config)

    class _Sink:
        pass

    sink = _Sink()
    sink.config = config  # type: ignore[attr-defined]
    from gateway.providers.binding import bind_provider_adapters

    bind_provider_adapters(sink, config)

    return {
        "environments": dict(resolve_environments(config)),
        "controllers": controllers,
        "admission_controller": controllers.get(config.provider_id),
        "principal_resolver": principal_resolver,
        "environment_adapters": getattr(sink, "environment_adapters", None),
        "provider_adapter": getattr(sink, "provider_adapter", None),
        "adapter_terminal_detection": bool(
            getattr(sink, "adapter_terminal_detection", False)),
    }


def _snapshot_for(prepared: RuntimeGeneration) -> Any:
    from gateway.config import ConfigSnapshot

    return ConfigSnapshot(
        generation=prepared.generation, config=prepared.config, source=prepared.source
    )


def build_generation(
    config: Any,
    *,
    generation_number: int = 1,
    source: str = "startup",
    previous: Optional[RuntimeGeneration] = None,
    base_generation: Any = None,
) -> RuntimeGeneration:
    """Construct and validate every executable binding for ``config``.

    Raises on any failure so an invalid adapter / registry / policy can
    never partially replace the active runtime. Durable services are
    reused from ``previous`` when compatible (credential store rows and
    accounting state are referenced, not copied).
    """
    from gateway.config import freeze_config, resolve_environments
    from gateway.runtime.composition_helpers import (
        build_controllers_for_config,
        shared_admission_policy_config,
    )

    # Install an immutable policy snapshot: every component below is
    # built from (and the generation publishes) this frozen copy, so no
    # holder of the config object can rewrite limits, permissions, or
    # upstream mappings mid-generation. The caller's original is never
    # mutated, keeping rejected candidates reusable.
    config = freeze_config(config)
    environments = dict(resolve_environments(config))
    controllers = build_controllers_for_config(config)

    principal_resolver = _build_principal_resolver(config)
    # C2-01: non-replay of uncertain execution (UNCERTAIN-instead-of-replay)
    # is the generation default: requests pinned to this generation
    # evaluate retries under the same rule even if the flag flips later.
    # The legacy UNKNOWN-retry contract is available ONLY through the
    # explicit compatibility switch FI_GW_LEGACY_UNKNOWN_RETRY=1
    # (documented risk: a replayed request may execute twice). An
    # explicit FI_GW_LIFECYCLE_V2=false value also selects the legacy
    # policy as a deliberate operator choice; =1 (or unset) keeps v2.
    _legacy_v2 = os.environ.get(
        "FI_GW_LIFECYCLE_V2", "").strip().lower()
    _legacy_replay = os.environ.get(
        "FI_GW_LEGACY_UNKNOWN_RETRY", "").strip().lower() in (
        "1", "true", "yes", "on")
    if _legacy_v2 in ("1", "true", "yes", "on"):
        lifecycle_v2 = True
    elif _legacy_v2 in ("0", "false", "no", "off"):
        lifecycle_v2 = False
    else:
        lifecycle_v2 = not _legacy_replay
    # The coordinator owns every request's attempt loop (adapter-owned
    # attempts plus verbatim passthrough); there is no legacy transport
    # left to opt into. The field stays on the generation for
    # compatibility; the FI_GW_COORDINATOR_EXECUTE switch is retired.
    coordinator_execute = True
    # Previous generation supplies ONLY intentionally stateful objects
    # (credential handles, views, health). Declarative decisions --
    # adapter bindings, controller set, budget attachment, AND the model
    # router -- are rebuilt from the candidate every time so a removed
    # binding disappears. Inheriting the previous router would let a
    # configuration change leave stale executable routing state.
    from gateway.credentials.runtime_store import credential_manager_from_env

    prev_credential_manager = getattr(previous, "credential_manager", None)
    credential_manager = credential_manager_from_env(prev_credential_manager)
    # Durable credential-health exclusions survive process restarts: an
    # exhausted/quarantined key stays unavailable until its reset
    # condition or operator requalification, never silently revived by
    # a restart. Opt-in via FI_GW_CREDENTIAL_HEALTH_FILE; when unset,
    # behavior is unchanged (process-local only). Reloads reuse the
    # live in-memory table, which every mutation already persisted.
    # P1-8: validate the durable health snapshot against a scratch
    # registry. Candidate preparation must not mutate the live
    # process-global registry (path or state) before the candidate is
    # installed; activation happens in build_runtime/install_generation.
    # A corrupt/unreadable snapshot in durable mode fails the candidate:
    # starting without required exclusions is silent fail-open.
    _health_path = os.environ.get(
        "FI_GW_CREDENTIAL_HEALTH_FILE", "").strip()
    if _health_path:
        from gateway.credentials.health import (
            LOAD_CORRUPT, LOAD_FRESH, CredentialHealthRegistry,
            classify_health_load)
        _scratch = CredentialHealthRegistry()
        _scratch.set_persistence_path(_health_path)
        _scratch_loaded, _scratch_error = _scratch.load(_health_path)
        _health_category = classify_health_load(
            _scratch_loaded, _scratch_error)
        if _health_category == LOAD_CORRUPT:
            raise RuntimeError(
                "credential-health snapshot is unreadable (%s); "
                "refusing candidate rather than starting without "
                "durable exclusions" % (_scratch_error,))
        if (_health_category == LOAD_FRESH
                and not os.path.exists(_health_path)):
            # Missing file is a normal first start -- but only where
            # the snapshot can actually be created. An uncreatable
            # path would silently downgrade durability to memory-only
            # after this candidate passes.
            _health_parent = os.path.dirname(_health_path) or "."
            if not (os.path.isdir(_health_parent) and os.access(
                    _health_parent, os.W_OK)):
                raise RuntimeError(
                    "credential-health snapshot %r cannot be created "
                    "(directory missing or not writable); refusing "
                    "candidate rather than starting without durable "
                    "exclusions" % (_health_path,))
    # P1-6: fail the candidate when two environment identities resolve
    # to the same upstream secret (e.g. a launcher aliasing the Jev
    # key to the general OpenRouter key), unless the sharing is
    # explicitly allowed -- and when a declared managed-only route
    # (Jev) has no usable credential at all. Runs for startup and
    # reload alike, before the generation serves anything.
    from gateway.credentials.resolution import (
        validate_candidate_credential_isolation)
    validate_candidate_credential_isolation(
        environments, config.provider_id, manager=credential_manager)
    # P1-04: every handle acquired below is tracked. A later binding
    # failure rolls back ONLY newly acquired handles (a fresh
    # credential store, a freshly opened ledger, disposable build
    # products); objects reused from the active generation are never
    # closed, and the installed generation is untouched.
    accounting_service: Any = None
    uncertain_attempts: Any = ()
    try:
        model_router = _build_model_router(config)
        # Declared-catalog references are validated here, not at first use:
        # a dangling provider/account/environment must reject the candidate
        # instead of routing half-configured. Provider adapters install onto
        # the generation fresh every build (never inherited).
        _validate_declared_spec_references(config, environments)
        provider_bindings = _compile_declared_provider_bindings(config)

        shared_budget = getattr(previous, "shared_budget", None)
        if _shared_admission_requested(config):
            shared_policy = shared_admission_policy_config(config)
            if shared_budget is None:
                from gateway.admission import SharedAdmissionBudget

                shared_budget = SharedAdmissionBudget.from_config(shared_policy)
            else:
                # Retained budget keeps in-flight reservations; the new
                # generation gets a policy view sharing those live counters.
                # The ACTIVE budget object is never mutated during
                # preparation, so a rejected candidate leaves old limits and
                # reservations exactly as they were.
                shared_budget = shared_budget.with_policy(shared_policy)
            for name, controller in controllers.items():
                controller.shared_budget = shared_budget
                shared_budget.register_controller(controller)
                controller.account = controller.account or name

        operational_views = getattr(previous, "operational_views", None)
        health_service = getattr(previous, "health_service", None)
        if _operational_views_requested():
            if operational_views is None:
                from gateway.observability.views import OperationalViews

                operational_views = OperationalViews()
            if health_service is None:
                from gateway.observability.health import HealthService, seed_provider_health

                health_service = HealthService()
                seed_provider_health(health_service, environments, config.provider_id)

        # Accounting is a durable deployment-level service: reuse the previous
        # generation's service (guard holds + ledger state) when the mode is
        # unchanged, never rebuild it per reload. Raises loudly when a
        # required mode cannot be satisfied.
        accounting_service, uncertain_attempts = _build_accounting_service(
            config, previous)

        # Bind provider adapters without mutating shared class state here; the
        # caller installs the returned mapping atomically with the generation.
        # Rebuilt from the candidate every time: no inheritance from the
        # previous generation, so an explicitly removed binding disappears
        # instead of surviving as a stale adapter.
        provider_adapter = None
        environment_adapters = {}
        terminal_detection = False
        try:
            env_adapters, global_adapter, bound_terminal = _bind_adapters(
                config)
            environment_adapters = dict(env_adapters or {})
            provider_adapter = global_adapter
            terminal_detection = bool(bound_terminal)
        except Exception as exc:
            # Unknown configured adapter names fail startup loudly; unregistered
            # per-environment providers fall back to legacy behavior inside the
            # binder itself.
            from gateway.providers import UnknownProviderError

            if isinstance(exc, UnknownProviderError):
                raise
            # Any other binder failure must not partially install.
            raise
    except Exception:
        # Preparation failed: roll back the candidate's own handles.
        # ``previous`` (the still-active generation) keeps everything
        # it owned -- reused credential handles, ledgers, guards, and
        # reservations are never closed or repointed here.
        discard_candidate_handles(
            credential_manager, accounting_service, active=previous)
        raise

    try:
        from gateway.providers.base import (
            snapshot_transport_policy_from_env as _snap_transport,
        )
        _transport_snapshot = _snap_transport()
    except Exception:
        _transport_snapshot = None
    _allow_loop = bool(getattr(
        _transport_snapshot, "allow_loopback_plaintext", False))
    _allow_insecure = bool(getattr(
        _transport_snapshot, "allow_insecure_upstream_auth", False))
    _allow_reuse = bool(getattr(
        _transport_snapshot, "allow_upstream_connection_reuse", False))
    return RuntimeGeneration(
        generation=generation_number,
        config=config,
        environments=environments,
        controllers=controllers,
        principal_resolver=principal_resolver,
        credential_manager=credential_manager,
        model_router=model_router,
        provider_adapter=provider_adapter,
        environment_adapters=environment_adapters,
        provider_adapters=provider_bindings,
        operational_views=operational_views,
        health_service=health_service,
        shared_budget=shared_budget,
        accounting_service=accounting_service,
        uncertain_attempts=tuple(uncertain_attempts),
        adapter_terminal_detection=bool(terminal_detection),
        lifecycle_v2=lifecycle_v2,
        transport_allow_loopback_plaintext=_allow_loop,
        transport_allow_insecure_auth=_allow_insecure,
        transport_allow_connection_reuse=_allow_reuse,
        coordinator_execute=coordinator_execute,
        source=source,
        base_generation=base_generation,
    )


def build_runtime(config: Any, source: str = "startup") -> Runtime:
    """Construct the initial runtime; fails loudly on invalid subsystems."""
    from gateway.config import ConfigManager

    manager: Any = None
    if os.environ.get("FI_GW_CONFIG_RELOAD", "").strip().lower() in (
        "1", "true", "yes", "on",
    ):
        manager = ConfigManager(config, source=source)
        generation_number = manager.generation
    else:
        generation_number = 1
    generation = build_generation(
        config, generation_number=generation_number, source=source
    )
    # Startup adopts the validated durable exclusions into the live
    # registry before the gateway accepts requests. A snapshot that
    # became unreadable after candidate validation fails startup
    # loudly rather than silently dropping required exclusions.
    from gateway.credentials.health import (
        LOAD_CORRUPT, activate_credential_health)
    _activated, _activation_error, _activation_category = (
        activate_credential_health())
    if _activation_category == LOAD_CORRUPT:
        raise RuntimeError(
            "credential-health snapshot is unreadable at startup "
            "(%s); refusing to serve without durable exclusions" % (
                _activation_error,))
    audit_log = None
    if manager is not None:
        try:
            from gateway.observability.audit import OperationalAuditLog

            audit_log = OperationalAuditLog()
        except Exception:
            audit_log = None
    return Runtime(generation=generation, manager=manager, audit_log=audit_log)


def publish_runtime_to_handler(runtime: Runtime, handler: Any) -> Any:
    """Mirror the active generation onto a serving handler class.

    The single dependency boundary between the composition root and the
    serving layer: every handler attribute the request path reads comes
    from ``runtime.generation`` (plus the manager/audit handles owned by
    the runtime itself). Startup and both reload paths call this after
    construction/installation, so no path can publish a mix of two
    generations. In-flight requests are unaffected: they pinned their
    own references per request before any swap.
    """
    generation = runtime.generation
    config = generation.config
    handler.runtime = runtime
    handler.config = config
    handler.config_manager = runtime.manager
    handler.operational_audit_log = runtime.audit_log
    handler.environments = generation.environments
    handler.admission_controllers = generation.controllers
    handler.admission_controller = generation.controllers.get(
        getattr(config, "provider_id", None))
    handler.principal_resolver = generation.principal_resolver
    handler.credential_manager = generation.credential_manager
    handler.model_router = generation.model_router
    handler.provider_adapter = generation.provider_adapter
    handler.environment_adapters = generation.environment_adapters
    handler.adapter_terminal_detection = bool(
        generation.adapter_terminal_detection)
    handler.operational_views = generation.operational_views
    handler.health_service = generation.health_service
    handler.lifecycle_v2 = bool(generation.lifecycle_v2)
    handler.coordinator_execute = bool(
        getattr(generation, "coordinator_execute", False))
    handler.accounting_service = generation.accounting_service
    handler.uncertain_attempts = generation.uncertain_attempts
    handler.transport_allow_loopback_plaintext = bool(
        getattr(generation, "transport_allow_loopback_plaintext", False))
    handler.transport_allow_insecure_auth = bool(
        getattr(generation, "transport_allow_insecure_auth", False))
    return handler


def adopt_handler_runtime(handler: Any, manager: Any = None,
                          audit_log: Any = None) -> Runtime:
    """Adopt live handler-class bindings into a Runtime.

    For reload paths that predate the composition root (tests and
    fixtures that wire ``GatewayHandler`` attributes directly): build a
    RuntimeGeneration from the CURRENTLY INSTALLED components instead of
    rebuilding them, so controller identity -- and with it the shared
    admission budget and in-flight reservations -- survives adoption.
    Subsequent reloads go through ``prepare_generation`` /
    ``install_generation`` like any other runtime.
    """
    controllers = dict(getattr(handler, "admission_controllers", None) or {})
    from gateway.config import freeze_config as _freeze_config

    adopted_config = getattr(handler, "config", None)
    # Adopted generations pin an immutable snapshot too: the live
    # handler object may keep mutating under the legacy reload path.
    if adopted_config is not None:
        try:
            adopted_config = _freeze_config(adopted_config)
        except Exception:
            pass
    shared_budget = None
    for controller in controllers.values():
        candidate = getattr(controller, "shared_budget", None)
        if candidate is not None:
            shared_budget = candidate
            break
    # P1-02: adopted generations freeze the transport opt-ins from the
    # environment at adoption time, exactly like build_generation --
    # otherwise the request pin would freeze the field defaults
    # (deny) and ignore an explicit operator opt-in.
    try:
        from gateway.providers.base import (
            snapshot_transport_policy_from_env as _snap_tp_adopt,
        )
        _adopt_tp = _snap_tp_adopt()
        _adopt_loop = bool(getattr(
            _adopt_tp, "allow_loopback_plaintext", False))
        _adopt_insec = bool(getattr(
            _adopt_tp, "allow_insecure_upstream_auth", False))
        _adopt_reuse = bool(getattr(
            _adopt_tp, "allow_upstream_connection_reuse", False))
    except Exception:
        _adopt_loop = False
        _adopt_insec = False
        _adopt_reuse = False
    generation = RuntimeGeneration(
        generation=(manager.generation if manager is not None
                    else int(getattr(getattr(handler, "config", None),
                                     "generation", 0) or 0)),
        config=adopted_config,
        environments=dict(getattr(handler, "environments", None) or {}),
        controllers=controllers,
        principal_resolver=getattr(handler, "principal_resolver", None),
        credential_manager=getattr(handler, "credential_manager", None),
        model_router=getattr(handler, "model_router", None),
        provider_adapter=getattr(handler, "provider_adapter", None),
        environment_adapters=dict(
            getattr(handler, "environment_adapters", None) or {}),
        operational_views=getattr(handler, "operational_views", None),
        health_service=getattr(handler, "health_service", None),
        shared_budget=shared_budget,
        adapter_terminal_detection=bool(
            getattr(handler, "adapter_terminal_detection", False)),
        accounting_service=getattr(handler, "accounting_service", None),
        uncertain_attempts=tuple(
            getattr(handler, "uncertain_attempts", None) or ()),
        lifecycle_v2=bool(getattr(handler, "lifecycle_v2", False)),
        coordinator_execute=bool(
            getattr(handler, "coordinator_execute", False)),
        transport_allow_loopback_plaintext=_adopt_loop,
        transport_allow_insecure_auth=_adopt_insec,
        transport_allow_connection_reuse=_adopt_reuse,
        source="adopted",
    )
    return Runtime(generation=generation, manager=manager,
                   audit_log=audit_log)


from gateway.runtime.generation_components import (
    SUPPORTED_RESERVATION_AUTHORITIES,
    _accounting_mode,
    _accounting_policy_signature,
    _budget_mode,
    _build_accounting_service,
    _build_model_router,
    _build_principal_resolver,
    _check_multiprocess_envelope,
    _compile_declared_provider_bindings,
    _compile_spend_limits,
    _operational_views_requested,
    _shared_admission_requested,
    _validate_declared_spec_references,
)


def _bind_adapters(config: Any) -> Any:
    from gateway.providers.binding import bind_provider_adapters

    class _Sink:
        pass

    sink = _Sink()
    sink.config = config  # type: ignore[attr-defined]
    bind_provider_adapters(sink, config)
    return (
        getattr(sink, "environment_adapters", None),
        getattr(sink, "provider_adapter", None),
        bool(getattr(sink, "adapter_terminal_detection", False)),
    )


def build_reload_candidate(previous_key: str, source: Any = None) -> Any:
    """Rebuild the reload candidate from the startup source (C2-03).

    ``source`` is the startup record ``{"kind": "toml"|"env", "path",
    "cli": {...}}`` (see ``record_startup_source`` below); ``None``
    means an environment-started process. Precedence mirrors startup
    exactly: the TOML file when the process started with ``--config``
    (re-read, so file edits apply), the FI_GW_* environment below it,
    and the saved startup CLI flags on top. The control credential
    active at reload time carries over when the rebuild does not name
    one. A vanished or unparsable startup TOML rejects the reload
    instead of silently switching the gateway to pure-environment
    policy.
    """
    from dataclasses import replace

    from gateway.config import (
        ConfigFileError,
        ConfigValidationError,
        build_config_from_file,
        env_rebuild_candidate,
    )

    source = dict(source or {})
    if source.get("kind") == "toml":
        path = source.get("path") or ""
        try:
            candidate = build_config_from_file(path)
        except ConfigFileError as exc:
            raise ConfigValidationError(
                [f"startup configuration file {path!r} unavailable: "
                 f"{exc}"]) from exc
        for field_name, value in (source.get("cli") or {}).items():
            if value is not None:
                setattr(candidate, field_name, value)
    else:
        return env_rebuild_candidate(previous_key)
    if previous_key and not candidate.status_api_key:
        candidate = replace(candidate, status_api_key=previous_key)
    return candidate


def record_startup_source(*, kind: str, path: Any = None,
                          cli: Any = None) -> Dict[str, Any]:
    """Remember how the process was configured (C2-03).

    Stored by the launcher at startup and handed back to
    :func:`build_reload_candidate` on SIGHUP, so a reload rebuilds
    from the same source instead of silently switching a
    TOML-started gateway to pure-environment policy.
    """
    return {
        "kind": kind,
        "path": path,
        "cli": dict(cli or {}),
    }
