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


def _build_principal_resolver(config: Any) -> Any:
    from gateway.security import PrincipalResolver

    return PrincipalResolver(
        permissions_by_client=getattr(config, "client_permissions", {}),
        quotas_by_client=getattr(config, "client_quotas", {}),
    )


def _shared_admission_requested(config: Any = None) -> bool:
    """Use one gateway budget whenever a generation serves multiple routes.

    The environment switch remains an opt-in for a single-route deployment.
    Multi-route generations always share the configured global ceiling; a
    per-environment copy silently multiplies the advertised gateway limit.
    """
    if os.environ.get("FI_GW_SHARED_ADMISSION", "").strip().lower() in (
        "1", "true", "yes", "on",
    ):
        return True
    if config is not None:
        try:
            from gateway.config import resolve_environments
            return len(resolve_environments(config)) > 1
        except Exception:
            # Candidate validation reports malformed route configuration;
            # do not invent a multi-route topology here.
            return False
    return False


def _operational_views_requested() -> bool:
    return os.environ.get("FI_GW_OPERATIONAL_VIEWS", "").strip().lower() in (
        "1", "true", "yes", "on",
    )


def _accounting_mode() -> str:
    return os.environ.get("FI_GW_ACCOUNTING_MODE", "memory").strip().lower()


def _budget_mode() -> str:
    return os.environ.get("FI_GW_BUDGET_MODE", "observe").strip().lower()


#: Supported cross-process reservation authorities for enforced
#: budgets. Empty: no shared reservation authority is implemented in
#: this release, so any multi-process deployment sharing an
#: accounting domain is rejected under enforce (fail closed).
SUPPORTED_RESERVATION_AUTHORITIES = frozenset()


def _check_multiprocess_envelope(budget: str) -> None:
    """Reject enforced multi-process operation without a shared authority.

    Budget reservations are coordinated in memory per process: two
    independent gateway processes would each admit to the full limit
    against the same accounting domain, even when they share one
    durable spend ledger (whose rows record settled spend, not live
    holds -- SQLite persistence alone is not enforcement). The same
    ledger file opened twice is already refused by the ledger's
    exclusive claim; this envelope covers the rest: separate ledger
    files (or separate hosts) behind one logical limit.

    Operators declare the deployment shape with FI_GW_PROCESS_COUNT
    (default 1). Under FI_GW_BUDGET_MODE=enforce with a count above 1,
    startup fails unless FI_GW_RESERVATION_AUTHORITY names a supported
    cross-process reservation authority -- none is implemented yet,
    so multi-process enforce is rejected with this diagnostic until
    the shared atomic reservation ledger lands (a separate
    architecture migration, explicitly out of scope here). Observe
    mode denies nothing, so process count is irrelevant there; the
    default single-process configuration is unaffected everywhere.
    """
    raw = os.environ.get("FI_GW_PROCESS_COUNT", "").strip()
    if not raw:
        count = 1
    else:
        try:
            count = int(raw)
        except (TypeError, ValueError):
            raise RuntimeError(
                "FI_GW_PROCESS_COUNT=%r is not an integer process "
                "count" % (raw,))
        if count < 1:
            raise RuntimeError(
                "FI_GW_PROCESS_COUNT=%r must be at least 1" % (raw,))
    if count <= 1 or budget != "enforce":
        return None
    authority = os.environ.get(
        "FI_GW_RESERVATION_AUTHORITY", "").strip().lower()
    if authority in SUPPORTED_RESERVATION_AUTHORITIES:
        return None
    raise RuntimeError(
        "FI_GW_BUDGET_MODE=enforce with FI_GW_PROCESS_COUNT=%d: "
        "enforced budgets cannot share an accounting domain across "
        "processes because reservations are coordinated in memory "
        "per process (each process would admit to the full limit). "
        "Set FI_GW_RESERVATION_AUTHORITY to a supported cross-process "
        "reservation authority; none is implemented in this release "
        "(supported: none), so run a single gateway process per "
        "accounting domain. The same ledger file opened by a second "
        "live process is already refused by the ledger exclusive "
        "claim; this envelope covers separate files/hosts behind one "
        "logical limit. Multi-process enforcement needs the shared "
        "atomic reservation ledger (not implemented; out of scope)."
        % (count,))
    return None


def _compile_spend_limits(config: Any, ledger: Any) -> list:
    """Compile enforceable spend limits from actual configuration.

    Per-client daily/monthly USD caps come from ``client_quotas`` (the
    same quota map admission already enforces for concurrency); an
    optional ``FI_GW_GLOBAL_DAILY_SPEND_USD`` env adds a gateway-wide
    daily cap shared across routes. No configured limit means nothing
    to enforce -- the caller must fail closed rather than run an
    "enforce" mode with an empty guard.
    """
    from decimal import Decimal

    from gateway.accounting.budgets import (
        BudgetPeriod,
        BudgetScope,
        _Limit,
    )

    limits = []
    quotas = getattr(config, "client_quotas", None) or {}
    for client, grant in quotas.items():
        # Frozen installed configs expose read-only mappings here, not
        # plain dicts -- accept any Mapping. Anything else is a malformed
        # enforced limit and must raise, never be silently skipped (a
        # skipped client quota is a silently unenforced spending cap).
        if not isinstance(grant, Mapping):
            raise RuntimeError(
                f"client quota for {client!r} must be a mapping of "
                f"quota keys to numbers, got {type(grant).__name__}")
        for key, period in (("max_daily_spend_usd", BudgetPeriod.DAILY),
                            ("max_monthly_spend_usd", BudgetPeriod.MONTHLY)):
            raw = grant.get(key)
            if raw is None:
                continue
            try:
                cap = Decimal(str(raw))
            except Exception as exc:
                raise RuntimeError(
                    f"client quota {key!r} for {client!r} is not a "
                    f"number: {raw!r}") from exc
            if not cap.is_finite():
                raise RuntimeError(
                    f"client quota {key!r} for {client!r} must be "
                    f"finite, got {raw!r}")
            if cap < 0:
                raise RuntimeError(
                    f"client quota {key!r} for {client!r} must be "
                    f"non-negative, got {raw!r}")
            if cap == 0:
                # Documented unlimited semantics: zero means no cap, the
                # same as an absent key. Compiling a zero limit would
                # flip unlimited to deny-all.
                continue
            limits.append(_Limit(
                BudgetScope.CLIENT, period, cap, client_identity=client))
    raw_global = os.environ.get("FI_GW_GLOBAL_DAILY_SPEND_USD", "").strip()
    if raw_global:
        try:
            cap = Decimal(raw_global)
        except Exception as exc:
            raise RuntimeError(
                "FI_GW_GLOBAL_DAILY_SPEND_USD is not a valid decimal: %r"
                % (raw_global,)) from exc
        if cap < 0:
            raise RuntimeError(
                "FI_GW_GLOBAL_DAILY_SPEND_USD must be non-negative")
        limits.append(_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, cap))
    return limits


def _compile_declared_provider_bindings(config: Any) -> Dict[str, Any]:
    """Validate file-declared ``[[providers]]`` and install adapters.

    Every declared provider must resolve through the adapter registry;
    an unregistered name fails generation construction loudly unless
    the explicit legacy-passthrough opt-in
    (``FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH=1``) is set --
    the same rule as the environment binding table, so a typo'd
    provider can never sit silently inert in configuration. Bindings
    are built fresh from the candidate every time and never inherited,
    so removing a provider removes its adapter. Returns
    ``{provider_name: adapter}`` (empty when nothing is declared).
    """
    from gateway.providers import UnknownProviderError
    from gateway.providers.registry import get

    declared = getattr(config, "declared_providers", None) or ()
    bindings: Dict[str, Any] = {}
    if not declared:
        return bindings
    passthrough = os.environ.get(
        "FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH", "",
    ).strip().lower() in ("1", "true", "yes", "on")
    for entry in declared:
        name = (entry.get("name", "") if isinstance(entry, Mapping)
                else "")
        if not name:
            continue
        try:
            bindings[name] = get(name)
        except UnknownProviderError:
            if passthrough:
                continue
            raise
    return bindings


def _validate_declared_spec_references(config: Any,
                                       environments: Any) -> None:
    """Fail closed on dangling model spec references.

    A declared model naming an account that is neither a declared
    ``[[accounts]]`` entry nor a known route, or an environment that is
    not a known environment, can never execute: the credential lookup
    and the route selection would both miss. Reject the candidate at
    generation construction instead of routing half-configured.
    """
    from gateway.config import declared_model_specs

    declared = getattr(config, "declared_accounts", None) or ()
    account_names = {
        entry.get("name", "") for entry in declared
        if isinstance(entry, Mapping)
    }
    known_accounts = set(account_names) | set(environments or {})
    known_envs = set(environments or {})
    for spec in declared_model_specs(config):
        account = spec.get("account", "")
        if account and account not in known_accounts:
            raise ValueError(
                f"declared model {spec.get('model_id', '')!r} references "
                f"unknown account {account!r}")
        environment = spec.get("environment", "")
        if environment and environment not in known_envs:
            raise ValueError(
                f"declared model {spec.get('model_id', '')!r} references "
                f"unknown environment {environment!r}")


def _build_model_router(config: Any) -> Any:
    """Compile declared ``[[models]]`` into a fresh Router per generation.

    Declarative routing state is rebuilt from the candidate every time:
    the previous generation's router is never inherited, so removing a
    model from the configuration removes it from routing instead of
    leaving a stale executable target behind. No declarations means no
    router (None) -- legacy model resolution is unchanged and stays
    opt-in. A duplicate or misshapen declaration raises instead of
    partially installing.
    """
    from gateway.config import declared_model_specs
    from gateway.models.registry import ModelRegistry
    from gateway.router.policy import RoutingPolicy
    from gateway.router.resolver import Router

    specs = declared_model_specs(config)
    if not specs:
        return None
    return Router(ModelRegistry(specs), RoutingPolicy())


def _accounting_policy_signature(config: Any, ledger_path: Any,
                                   prices_path: Any, prices_digest: Any,
                                   limits: Any) -> Any:
    """Comparable identity of one generation's accounting policy.

    Storage backend, budget mode, ledger location, price content, and
    every compiled monetary limit. Two generations with equal
    signatures enforce identical policy over (possibly) shared state;
    any difference forces a rebuild so new pricing/limits apply to new
    work while outstanding reservations migrate (see below).
    """
    key = []
    for lim in limits:
        key.append((
            lim.scope.name, lim.period.name, str(lim.limit),
            lim.client_identity or "", lim.provider or "",
            lim.account or "",
        ))
    return (ledger_path, prices_path, prices_digest, tuple(sorted(key)))


def _build_accounting_service(config: Any, previous: Any = None) -> Any:
    """Construct (or reuse) the generation's accounting service.

    Storage (``FI_GW_ACCOUNTING_MODE``) and enforcement
    (``FI_GW_BUDGET_MODE``) are independent settings -- ``durable``
    storage is NOT enforcement:

    - ``disabled``: no service; the coordinator skips preflight/record.
    - ``memory`` (default): in-process ledger.
    - ``durable``/``sqlite``: SQLite WAL ledger at ``FI_GW_LEDGER_PATH``
      so spend survives restarts; startup fails loudly when the path is
      missing or unwritable.

    Budget mode:

    - ``observe`` (default): unbounded guard -- every attempt is
      accounted, nothing is denied. A valid price file
      (``FI_GW_PRICES_PATH``), when given, prices actual recorded usage;
      otherwise an empty price table records everything unpriced.
    - ``enforce``: strictly-priced guard compiled from real limits
      (per-client quota caps + optional global daily cap) over a
      validated price file (``FI_GW_PRICES_PATH``) on durable storage.
      Missing prices, missing limits, or non-durable storage raise at
      startup instead of silently running observe-only. Unquantified
      uncertain liabilities deny their scope until reconciled.

    A previous generation's service is reused wholesale only when the
    full policy signature matches (modes, ledger location, price
    content, compiled limits). On any policy change the ledger object
    is preserved when storage is unchanged and the rebuilt guard SHARES
    the previous guard's live reservation state (lock, holds,
    liabilities) from birth -- nothing is repointed, moved, or cleared
    during preparation, so rejecting the candidate changes nothing
    observable. The new pricing/limits govern new work while in-flight
    reservations settle through the shared state. A freshly opened
    ledger is closed again if the candidate fails before publication,
    so a rejected reload never leaks a connection or ownership claim.
    When a durable ledger is freshly opened,
    dispatched-but-unsettled attempts left by a killed process are
    reconciled to UNCERTAIN (returned alongside the service) -- never
    silently released as if no spending occurred.

    Fail-closed: ``FI_GW_REQUIRE_PRICING=1`` demands a validly
    configured price source -- it raises only when pricing is required
    but no usable price file exists, not whenever the flag is set.
    """
    import hashlib

    from gateway.accounting.budgets import BudgetGuard
    from gateway.accounting.pricing import PriceTable
    from gateway.accounting.service import AccountingService

    mode = _accounting_mode()
    if mode in ("disabled", "off", "none"):
        return None, []
    budget = _budget_mode()
    if budget not in ("observe", "enforce"):
        raise RuntimeError(
            f"unknown FI_GW_BUDGET_MODE={budget!r}; expected 'observe' "
            "or 'enforce'")

    require_pricing = os.environ.get(
        "FI_GW_REQUIRE_PRICING", "").strip().lower() in (
        "1", "true", "yes", "on",
    )
    prices_path = os.environ.get("FI_GW_PRICES_PATH", "").strip() or None
    prices_digest = None
    prices: Any = None
    if prices_path is not None:
        from gateway.accounting.pricing import load_price_table

        try:
            with open(prices_path, "rb") as handle:
                prices_digest = hashlib.sha256(handle.read()).hexdigest()
        except OSError as exc:
            raise RuntimeError(
                "cannot read price file %r: %s" % (prices_path, exc)
            ) from exc
        try:
            prices = load_price_table(prices_path)
        except ValueError as exc:
            raise RuntimeError(
                "invalid price file %r: %s" % (prices_path, exc)) from exc
    elif budget == "enforce":
        raise RuntimeError(
            "FI_GW_BUDGET_MODE=enforce requires FI_GW_PRICES_PATH: "
            "enforced spending needs a validated price file."
        )
    elif require_pricing:
        raise RuntimeError(
            "FI_GW_REQUIRE_PRICING is set but no price source is "
            "configured: set FI_GW_PRICES_PATH to a validated price "
            "file. Pricing is required, but none is validly configured."
        )

    ledger_path = os.environ.get("FI_GW_LEDGER_PATH", "").strip() or None
    if budget == "enforce" and mode not in ("durable", "sqlite"):
        raise RuntimeError(
            "FI_GW_BUDGET_MODE=enforce requires durable accounting "
            "storage: set FI_GW_ACCOUNTING_MODE=durable (or sqlite) "
            "with FI_GW_LEDGER_PATH. In-process ledgers cannot "
            "coordinate reservations across restarts."
        )
    _check_multiprocess_envelope(budget)
    if mode in ("durable", "sqlite") and not ledger_path:
        raise RuntimeError(
            "durable accounting storage requires FI_GW_LEDGER_PATH"
        )

    limits = _compile_spend_limits(config, None) if budget == "enforce" else []
    if budget == "enforce" and not limits:
        raise RuntimeError(
            "FI_GW_BUDGET_MODE=enforce has no configured spend "
            "limits: set per-client max_daily/max_monthly_spend_usd "
            "quotas or FI_GW_GLOBAL_DAILY_SPEND_USD."
        )
    signature = (
        mode, budget,
        _accounting_policy_signature(
            config, ledger_path, prices_path, prices_digest, limits),
    )

    prev_service = getattr(previous, "accounting_service", None)
    if (prev_service is not None
            and getattr(prev_service, "accounting_policy", None)
            == signature):
        return prev_service, []

    # Policy changed (or first build): rebuild guard/prices/service, but
    # keep the ledger object whenever storage is unchanged so spend
    # history, lifecycle markers, and the open connection survive the
    # reload. Outstanding reservations migrate to the new guard; new
    # pricing and limits govern new work.
    prev_ledger = getattr(prev_service, "ledger", None)
    prev_guard = getattr(prev_service, "guard", None)
    prev_signature = getattr(prev_service, "accounting_policy", None)
    # Signature shape: (mode, budget, (ledger_path, prices_path,
    # prices_digest, limits_key)). The ledger object is reusable only
    # when both the mode and the ledger location are unchanged.
    reuse_ledger = (
        prev_ledger is not None
        and isinstance(prev_signature, tuple)
        and len(prev_signature) == 3
        and prev_signature[0] == mode
        and isinstance(prev_signature[2], tuple)
        and prev_signature[2][0] == ledger_path
    )
    fresh_open = False
    if reuse_ledger:
        ledger = prev_ledger
    elif mode in ("durable", "sqlite"):
        from gateway.accounting.ledger import SqliteSpendLedger

        # Spend holds are process-local: enforced multi-process
        # operation would silently split limits, so the exclusive claim
        # fails a second live process closed instead. Observe-mode and
        # memory ledgers are unaffected.
        ledger = SqliteSpendLedger(
            ledger_path, exclusive=(budget == "enforce"))
        fresh_open = True
    elif mode in ("memory", ""):
        from gateway.accounting.ledger import SpendLedger

        ledger = SpendLedger()
    else:
        raise RuntimeError(
            f"unknown FI_GW_ACCOUNTING_MODE={mode!r}; expected 'disabled', "
            "'memory', 'durable', or 'sqlite'"
        )
    shared_state_guard = (
        prev_guard if prev_guard is not None and prev_guard._ledger is ledger
        else None
    )
    try:
        if budget == "enforce":
            if shared_state_guard is not None:
                guard = shared_state_guard.with_policy(
                    tuple(limits), deny_unquantified=True)
            else:
                guard = BudgetGuard(
                    ledger, tuple(limits), deny_unquantified=True)
            service = AccountingService(
                ledger, guard, prices, strict_unpriced=True,
            )
        else:
            if shared_state_guard is not None:
                guard = shared_state_guard.with_policy(
                    BudgetGuard.unbounded_global(ledger)._limits,
                    deny_unquantified=False,
                )
            else:
                guard = BudgetGuard.unbounded_global(ledger)
            table = (prices if prices is not None else PriceTable(
                provider="*", version="empty", rates={}))
            service = AccountingService(
                ledger, guard, table, strict_unpriced=False,
            )
        uncertain: list = []
        if fresh_open:
            uncertain = service.reconcile_unsettled()
    except Exception:
        if fresh_open:
            try:
                ledger.close()
            except Exception:
                pass
        raise
    service.accounting_mode = mode  # type: ignore[attr-defined]
    service.budget_mode = budget  # type: ignore[attr-defined]
    service.accounting_policy = signature  # type: ignore[attr-defined]
    # P0-04: a rebuilt service on the same ledger inherits the
    # previous generation's unresolved degraded/pending state, so a
    # policy reload can neither silently clear degraded admission nor
    # drop an interrupted settlement. Different ledgers share
    # nothing (different books).
    try:
        service.share_recovery_state_with(prev_service)
    except Exception:
        pass
    return service, uncertain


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
