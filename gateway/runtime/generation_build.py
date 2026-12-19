"""Compile validated configuration into executable runtime generations."""
from __future__ import annotations

import os
from typing import Any, Optional

from gateway.admission_adaptive_profiles import AdaptiveTargetProfile
from gateway.context.preservation import (
    CachePreservationController,
    CachePreservationPolicy,
)
from gateway.environment import gateway_env
from gateway.runtime.context import (
    RuntimeGeneration, discard_candidate_handles,
)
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
    # Native batch executor authority: installed ONLY when the operator
    # allowlists native providers (LOCUS_BATCH_NATIVE_PROVIDERS). Empty
    # allowlist (default) -> no authority -> native dispatch stays off
    # and handler executor construction fails closed. Carried on the
    # dedicated RuntimeGeneration field (never in controllers, which
    # must stay AdmissionController-only).
    _batch_executor_authority = None
    _native_providers = tuple(
        getattr(config, "batch_native_providers", ()) or ())
    if _native_providers:
        from gateway.batch.store import BatchExecutorAuthority
        _batch_executor_authority = BatchExecutorAuthority(
            executor_id="native-batch-executor",
            generation=int(generation_number))

    principal_resolver = _build_principal_resolver(config)
    # C2-01: non-replay of uncertain execution (UNCERTAIN-instead-of-replay)
    # is the generation default: requests pinned to this generation
    # evaluate retries under the same rule even if the flag flips later.
    # The legacy UNKNOWN-retry contract is available ONLY through the
        # explicit compatibility switch LOCUS_LEGACY_UNKNOWN_RETRY=1
    # (documented risk: a replayed request may execute twice). An
        # explicit LOCUS_LIFECYCLE_V2=false value also selects the legacy
    # policy as a deliberate operator choice; =1 (or unset) keeps v2.
    _legacy_v2 = (gateway_env("LIFECYCLE_V2", "") or "").strip().lower()
    _legacy_replay = (gateway_env("LEGACY_UNKNOWN_RETRY", "") or "").strip().lower() in (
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
    # compatibility; the LOCUS_COORDINATOR_EXECUTE switch is retired.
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
    # a restart. Opt-in via LOCUS_CREDENTIAL_HEALTH_FILE; when unset,
    # behavior is unchanged (process-local only). Reloads reuse the
    # live in-memory table, which every mutation already persisted.
    # P1-8: validate the durable health snapshot against a scratch
    # registry. Candidate preparation must not mutate the live
    # process-global registry (path or state) before the candidate is
    # installed; activation happens in build_runtime/install_generation.
    # A corrupt/unreadable snapshot in durable mode fails the candidate:
    # starting without required exclusions is silent fail-open.
    _health_path = (gateway_env("CREDENTIAL_HEALTH_FILE", "") or "").strip()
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
        if model_router is not None and hasattr(model_router, "_registry"):
            for controller in controllers.values():
                if hasattr(controller, "reconcile_scope_targets"):
                    controller.reconcile_scope_targets(model_router._registry)
        # Declared-catalog references are validated here, not at first use:
        # a dangling provider/account/environment must reject the candidate
        # instead of routing half-configured. Provider adapters install onto
        # the generation fresh every build (never inherited).
        _validate_declared_spec_references(
            config, environments, credential_manager=credential_manager)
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
    _reuse_providers = tuple(getattr(
        _transport_snapshot, "upstream_connection_reuse_providers", ()) or ())
    # The PHYSICAL capacity authority mode is pinned into the
    # generation at build time.
    #
    # The native batch path must be admitted by the SAME authority that
    # enforces the physical ceilings, so the mode must be a property of
    # the INSTALLED generation, not of the process's current global
    # configuration: a reload must never slide the authority under a
    # generation that is already serving.
    from gateway.runtime.capacity_authority import (
        configured_default_mode as _configured_default_mode,
    )
    # Candidate config validation owns rejection. Do not swallow an invalid
    # authority setting and publish a generation with an ambiguous mode.
    _capacity_mode = _configured_default_mode(config)
    _transport_backend = str(getattr(config, "transport_backend", "python") or "python").strip().lower()
    if _transport_backend not in {"python", "vector", "shadow"}:
        raise ValueError(f"unsupported transport_backend {_transport_backend!r}")
    _vector_socket = str(getattr(config, "vector_transport_socket", "") or "")
    _vector_uid = getattr(config, "vector_transport_expected_uid", None)
    _cache_opt_mode = str(getattr(config, "cache_optimization_mode", "observe") or "observe").strip().lower()
    if _cache_opt_mode not in {"disabled", "observe", "advisory", "active"}:
        raise ValueError(f"unsupported cache_optimization_mode {_cache_opt_mode!r}")
    _cache_opt_obj = str(getattr(config, "cache_optimization_objective", "balanced") or "balanced").strip().lower()
    if _cache_opt_obj not in {"throughput", "latency", "economy", "balanced"}:
        raise ValueError(f"unsupported cache_optimization_objective {_cache_opt_obj!r}")
    _cache_pres_enabled = bool(getattr(config, "cache_preservation_enabled", False))
    # LOC-R32-006: Construct bounded CachePreservationController as generation owner
    # (disabled by default until explicitly enabled and qualified).
    _preservation_controller = CachePreservationController(
        policy=CachePreservationPolicy(enabled=_cache_pres_enabled),
    )
    # LOC-R32-013 / R32-021: Validate configured adaptive_target_profiles fail-closed.
    _raw_profiles = getattr(config, "adaptive_target_profiles", None) or {}
    if _raw_profiles:
        if not isinstance(_raw_profiles, dict):
            raise ValueError("adaptive_target_profiles must be a mapping")
        for _pk, _pv in _raw_profiles.items():
            if isinstance(_pv, AdaptiveTargetProfile):
                continue
            if isinstance(_pv, dict):
                AdaptiveTargetProfile(**_pv)
            else:
                raise ValueError(f"invalid adaptive_target_profile for {_pk!r}")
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
        transport_connection_reuse_providers=_reuse_providers,
        transport_backend=_transport_backend,
        vector_transport_socket=_vector_socket,
        vector_transport_expected_uid=_vector_uid,
        cache_optimization_mode=_cache_opt_mode,
        cache_optimization_objective=_cache_opt_obj,
        cache_preservation_enabled=_cache_pres_enabled,
        preservation_controller=_preservation_controller,
        coordinator_execute=coordinator_execute,
        batch_executor_authority=_batch_executor_authority,
        source=source,
        base_generation=base_generation,
        capacity_mode=_capacity_mode,
    )
