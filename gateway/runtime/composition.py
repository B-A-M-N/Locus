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

from gateway.runtime.publication import (
    adopt_handler_runtime, publish_runtime_to_handler,
)
from gateway.runtime.generation_build import (
    _bind_adapters, build_generation,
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
