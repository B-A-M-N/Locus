"""gateway.runtime.composition — authoritative runtime construction.

Builds one validated RuntimeGeneration from configuration before it is
published. A valid GatewayConfig alone never implies executable bindings.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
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
from gateway.runtime.batch_runtime_owner import BatchRuntimeOwner
from gateway.runtime.publication_plan import GenerationPublicationPlan
from gateway.runtime.publication_errors import RuntimePublicationError
from gateway.runtime.publication_results import PublicationEffectResult
from gateway.runtime.generation_publication import (
    GenerationPublicationCoordinator,
)
from gateway.runtime.composition_go import (
    _go_authority_client,
    _go_operator_authority_client,
    _POLICY_ENGINE_DEFAULTS,
    _scope_key,
    build_capacity_policy_snapshot,
    _go_policy_required,
    _restored_reservation_ids,
    claim_and_reconcile_recovered_reservations,
    reconcile_go_target_overrides,
    publish_go_policy_for_generation,
)
# NOTE: the client seams (``_serving_go_client`` and
# ``_operator_broker_client``) are deliberately NOT re-exported here.
# They live in ``composition_go`` -- the module that owns the
# publication path -- and a second binding in this module would let a
# replacement land on a name the call site never reads, which is how
# the publication path silently fell back to the REAL shared client
# and reported ``socket_down`` instead of the state under test.



# Engine-mirrored defaults for policy fields the GatewayConfig does not
# carry. These match concurrency/engine.go withDefaults() so a snapshot
# built from config validates without operator overrides.


@dataclass
class Runtime:
    """Live gateway runtime: active generation plus install lock."""

    generation: RuntimeGeneration
    manager: Any = None
    audit_log: Any = None
    # Process configuration provenance used to rebuild reload candidates.
    # The CLI owns and pins this alongside the manager; it is not request or
    # handler-class state.
    startup_source: Any = None
    # Process-owned optional request telemetry sink. The serve loop creates
    # and closes it; handlers resolve it through the serving application.
    request_log_sink: Any = None
    _lock: Any = field(default_factory=threading.Lock, repr=False)
    _publication_failure: tuple[str, ...] = field(
        default=(), init=False, repr=False)
    _publication_effects: tuple[PublicationEffectResult, ...] = field(
        default=(), init=False, repr=False)
    # Last successful Go policy publication receipt (three distinct
    # identifiers: runtime generation, policy revision/fingerprint,
    # authority epoch). None means unverified: Python mode, never
    # published, or the last publication failed with the dispatch
    # barrier retained. C-5 readiness consumes this.
    _go_policy_receipt: Any = field(default=None, init=False, repr=False)
    # The capacity-authority client this runtime serves with, in Go
    # mode. The composition creates it once and the runtime hands it to
    # the paths that need it (readiness, the control plane, recovery),
    # so no caller looks a client up in a global: the client is an
    # injected dependency of the runtime, not a lookup.
    go_capacity_client: Any = field(default=None, init=False, repr=False)
    # The OPERATOR-role client: the authority's own mutations (policy
    # installation, drain, recovery reconcile) are performed under the
    # operator identity, so they use a different client than the
    # admission path.
    go_operator_client: Any = field(default=None, init=False, repr=False)
    # Process-owned batch store/service and native polling lifecycle. The
    # request handler is a consumer, not the lifecycle state owner.
    batch_runtime_owner: Any = field(
        default_factory=BatchRuntimeOwner, init=False, repr=False)
    # Python-owned adaptive decisions projected into Go's physical target
    # caps. This is runtime policy state, not a second planner; each entry is
    # installed only after an operator-role CAS publication verifies.
    _go_adaptive_target_caps: dict[str, int] = field(
        default_factory=dict, init=False, repr=False)
    # The WORKER half of a recovery transfer performed at startup: the
    # claim id the OPERATOR must authorize so the retained reservations
    # are rebound to this worker.
    #
    # The serving process performs the worker half only. The operator
    # half (the approval) is issued by the operator identity through
    # the operator control plane: the serving process must not acquire
    # unrestricted operator authority to close its own recovery.
    _go_recovery_claim: Any = field(default=None, init=False, repr=False)
    # Active Go-authoritative operator target overrides, layered over
    # the config-built snapshot on every sidecar publication (install
    # and operator transactions alike). {target_id: {limit, expires_at,
    # target_key, model, reason}}. Owned by the operator plane under
    # the runtime publication lock; the install effect prunes expired
    # entries, the sweeper removes them promptly at TTL.
    _go_target_overrides: Any = field(default=None, init=False, repr=False)

    @property
    def config(self) -> Any:
        return self.generation.config

    @property
    def publication_failure(self) -> tuple[str, ...]:
        """Required post-swap effects that failed for the active generation."""
        return self._publication_failure

    @property
    def publication_effects(self) -> tuple[PublicationEffectResult, ...]:
        """Content-free outcomes for the active generation's effect plan."""
        return self._publication_effects

    def assert_dispatch_ready(self) -> None:
        """Fail closed while required generation registries are uncertain."""
        if self._publication_failure:
            raise RuntimePublicationError(
                self.generation.generation, self._publication_failure,
                outcomes=self._publication_effects)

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
                           expected: int | None = None,
                           source_commit: Any = None) -> RuntimeGeneration:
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
        generation) and drain naturally. A post-swap registry-effect failure
        raises :class:`RuntimePublicationError` and blocks new dispatch while
        preserving the manager/runtime generation already committed.

        ``source_commit`` is an optional durable document owner callback. It
        runs inside the manager's generation-CAS transaction, after candidate
        validation and before the manager snapshot swap. A stale or invalid
        generation therefore cannot commit a source document.
        """
        from gateway.config import GenerationConflict

        if source_commit is not None and self.manager is None:
            raise RuntimeError(
                "durable configuration updates require a ConfigManager")

        with self._lock:
            previous_generation = self.generation
            if (expected is not None
                    and expected != previous_generation.generation):
                # Stale precondition: the unpublished candidate is
                # disposed (its solely-owned handles roll back) and
                # nothing is installed.
                discard_generation(prepared, previous_generation)
                raise GenerationConflict(
                    expected, previous_generation.generation)
            base = getattr(prepared, "base_generation", None)
            if base is not None and base != previous_generation.generation:
                # Prepared against an older active generation (concurrent
                # reload won the race): reject rather than publish stale
                # derived bindings. Generations built without a recorded
                # base (initial startup, tests) skip this check. The
                # loser is disposed; the winner keeps everything.
                discard_generation(prepared, previous_generation)
                raise GenerationConflict(base, previous_generation.generation)
            # Resolve imports and derive the exact route set before changing
            # either the manager or the active generation. These operations
            # are pure preparation; registry mutations remain post-swap.
            try:
                effect_plan = self._prepare_generation_effects(
                    prepared, previous_generation)
            except Exception:
                discard_generation(prepared, previous_generation)
                raise
            previous_publication_failure = self._publication_failure
            previous_publication_effects = self._publication_effects
            # Block request planning before the manager transaction starts:
            # requests do not acquire this install lock, and the manager
            # publishes its own snapshot before Runtime adopts that snapshot.
            self._publication_failure = ("publication_in_progress",)
            self._publication_effects = (
                PublicationEffectResult("generation_publication", "pending"),)
            if self.manager is not None:
                # Supported manager transaction (owns its lock, counter,
                # and validation): never assign manager internals directly.
                try:
                    installed_number = self.manager.install(
                        prepared.config,
                        source=prepared.source or "reload",
                        expected_generation=expected,
                        before_publish=source_commit,
                    )
                    installed_config = self.manager.snapshot.config
                except Exception:
                    manager_generation = getattr(
                        self.manager, "generation", self.generation.generation)
                    if manager_generation != previous_generation.generation:
                        # The manager advanced but Runtime could not adopt
                        # its snapshot. Keep dispatch blocked: rolling back
                        # only one side would create a mixed generation.
                        self._publication_failure = (
                            "manager_runtime_divergence",)
                        self._publication_effects = (
                            PublicationEffectResult(
                                "manager_runtime_divergence", "failed",
                                "generation_mismatch"),)
                        raise RuntimePublicationError(
                            manager_generation,
                            self._publication_failure,
                            outcomes=self._publication_effects)
                    self._publication_failure = previous_publication_failure
                    self._publication_effects = previous_publication_effects
                    # Validation/conflict before manager publication: the
                    # candidate is rejected and its handles can be disposed.
                    discard_generation(prepared, previous_generation)
                    raise
                # The manager seals its own stamped copy on install. Adopt
                # that object (not the unstamped prepared copy) so the
                # generation, the manager snapshot, and every handler
                # attribute mirrored from the generation share ONE
                # authoritative config object. It is field-equal to the
                # prepared copy the components were built from (freeze is
                # deterministic; only the installed generation stamp is
                # added), so no binding observes a different policy.
                published = replace(
                    prepared, generation=installed_number,
                    config=installed_config)
            else:
                published = replace(
                    prepared,
                    generation=self.generation.generation + 1,
                )
            # The barrier remains raised through the manager/runtime swap and
            # required registry effects. Requests cannot observe a partially
            # published generation.
            self.generation = published
            # Keep post-swap effects in install order. Otherwise a slower
            # earlier route-set sync can overwrite a newer generation's
            # route set after the later install has already returned.
            try:
                self._publish_generation_effects(published, effect_plan)
            except RuntimePublicationError:
                raise
            except Exception as exc:
                self._publication_failure = ("generation_publication",)
                self._publication_effects = (
                    PublicationEffectResult(
                        "generation_publication", "failed", "effect_error"),)
                raise RuntimePublicationError(
                    published.generation,
                    self._publication_failure,
                    outcomes=self._publication_effects) from exc
            return published

    @staticmethod
    def _prepare_generation_effects(
        prepared: RuntimeGeneration,
        previous: RuntimeGeneration | None = None,
    ) -> GenerationPublicationPlan:
        """Resolve required effect owners and candidate route identities."""
        from gateway.credentials.health import activate_credential_health
        from gateway.credentials import route_state
        from gateway.credentials.resolution import (
            MANAGED_ONLY_ENVIRONMENTS, effective_env_credentials,
        )

        controllers = getattr(prepared, "controllers", None) or {}
        known_routes = set(controllers.keys()) | set(
            MANAGED_ONLY_ENVIRONMENTS)
        provider_primary = (getattr(
            getattr(prepared, "config", None), "provider_id", "") or ""
        ).strip()
        if provider_primary:
            known_routes.add(provider_primary)
        external_credentials = effective_env_credentials(
            getattr(prepared, "environments", {}) or {}, provider_primary)
        return GenerationPublicationPlan(
            activate_health=activate_credential_health,
            route_state=route_state,
            known_routes=frozenset(known_routes),
            external_credentials=external_credentials,
            batch_provider_profiles=dict(
                getattr(prepared.config, "batch_provider_profiles", {}) or {}),
            previous_controllers=dict(
                getattr(previous, "controllers", None) or {}),
            go_policy_required=_go_policy_required(
                getattr(prepared, "config", None)),
        )

    def _publish_generation_effects(
        self, published: RuntimeGeneration,
        effect_plan: GenerationPublicationPlan,
    ) -> None:
        """Delegates to the ONE publication sequencer (F06)."""
        GenerationPublicationCoordinator(self).publish_generation_effects(
            published, effect_plan)

#: Settings that CANNOT be hot-reloaded: they bind the listener socket or
#: size the worker topology at startup. A reload changing any of these is
#: rejected with a typed 400 naming them; the operator must restart.
RESTART_REQUIRED_FIELDS = (
    "bind",
    "port",
    "max_inbound_connections",
    "request_header_timeout",
    "log_file",
    "client_key_store_path",
    "production_environments",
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
    from gateway.environment import gateway_env
    if gateway_env("CONFIG_RELOAD", "").strip().lower() in (
        "1", "true", "yes", "on",
    ):
        manager = ConfigManager(config, source=source)
        generation_number = manager.generation
    else:
        generation_number = 1
    generation = build_generation(
        config, generation_number=generation_number, source=source
    )
    audit_log = None
    if manager is not None:
        try:
            from gateway.observability.audit import OperationalAuditLog

            audit_log = OperationalAuditLog()
        except Exception:
            audit_log = None
    runtime = Runtime(generation=generation, manager=manager,
                      audit_log=audit_log)
    # Startup and reload use the same validated effect plan, sequencer,
    # fail-closed latch, and operator-visible outcome projection.
    runtime._publish_generation_effects(
        generation, Runtime._prepare_generation_effects(generation))
    # Startup recovery claims remain specific to the worker process. They
    # follow successful policy publication and do not acquire operator
    # authority to approve their own claim.
    if _go_policy_required(generation.config):
        # The sidecar may be in RECOVERY MODE after a restart: it
        # holds outstanding liability and refuses new grants until an
        # authenticated worker reconciles it.
        #
        # The recovering WORKER is this process, so it performs the
        # WORKER half of the transfer (the claim) here. The OPERATOR
        # half (the approval) must be issued by the operator identity
        # through the operator control plane: the serving process must
        # not acquire unrestricted operator authority to close its own
        # recovery.
        #
        # A claim is only made when the sidecar actually reports a
        # pending recovery: claiming unconditionally would create a
        # recovery intent on every startup.
        try:
            _client = runtime.go_capacity_client
            _detail = dict(getattr(_client.snapshot(), "detail", None) or {})
            if _detail.get("recovery_pending"):
                _retained = _detail.get("retained")
                try:
                    _retained = int(_retained or 0)
                except (TypeError, ValueError):
                    _retained = 0
                if _retained > 0:
                    runtime._go_recovery_claim = (
                        claim_and_reconcile_recovered_reservations(
                            _client, _restored_reservation_ids(_client)))
        except Exception:
            pass
    return runtime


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
