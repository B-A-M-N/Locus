"""F06: the ONE sequencer for generation publication effects.

Generation publication used to be spread across surfaces: the go-policy
publication, credential identity activation, credential health
adoption, and the administrable route-set synchronization each lived as
inline blocks in Runtime, and only the failure latch held them
together. They are now GenerationPublicationCoordinator, which owns the
SEQUENCE and the fail-closed latch verbatim:

- Go capacity policy is the FIRST required effect when Go mode is
  configured: no request may execute under a Python-built policy the
  sidecar never installed. The dispatch barrier is raised before the
  manager transaction and STAYS raised when this effect fails.
- The override record is persisted before publication and reconciled
  (in-memory wins; the durable record supplies what a restart lost) --
  reconciliation never blocks publication; the publication readback is
  the authoritative transition.
- Effect failures keep the installed generation but are latched into
  the runtime publication failure tuple and surfaced to the caller via
  RuntimePublicationError; the barrier stays raised.

The runtime keeps a thin delegator; nothing else changes.
"""
from __future__ import annotations

from typing import Any

from gateway.runtime.composition_go import (
    _go_authority_client,
    _go_operator_authority_client,
    publish_go_policy_for_generation,
    reconcile_go_target_overrides,
)


from gateway.runtime.publication_errors import RuntimePublicationError
from gateway.runtime.publication_plan import GenerationPublicationPlan
from gateway.runtime.publication_results import PublicationEffectResult


class GenerationPublicationCoordinator:
    """Owns the generation publication effect sequence and its latch."""

    def __init__(self, runtime) -> None:
        self._runtime = runtime

    def publish_generation_effects(
        self, published, effect_plan: GenerationPublicationPlan,
    ) -> None:
        """Apply required registry effects and latch failures fail-closed."""
        if not isinstance(effect_plan, GenerationPublicationPlan):
            raise TypeError("generation publication requires a validated plan")
        runtime = self._runtime
        failures = []
        outcomes = []

        def record(effect: str, status: str, failure_code=None) -> None:
            outcomes.append(PublicationEffectResult(
                effect, status, failure_code))
            if status == "failed":
                failures.append(effect)

        # Go capacity policy is the first required effect when Go mode is
        # configured: no request may execute under a Python-built policy
        # the sidecar never installed. The dispatch barrier is already
        # raised (set before the manager transaction) and stays raised
        # when this effect fails.
        if effect_plan.go_policy_required:
            # The Go effect read-merges the override record (in-memory
            # plus persisted), reconciles, publishes, and prunes. The
            # operator override lifecycle mutates and publishes the SAME
            # record under the handler's runtime publication lock
            # (mirrored onto the runtime at startup). Without this lock
            # an install could publish a policy built from a snapshot
            # taken before an operator merge, silently dropping the
            # override while its record and receipt still claim it is
            # enforced. Lock ordering is one-way (Runtime._lock is held
            # here, then this lock; the lifecycle holds only this lock),
            # so no deadlock is possible.
            _publication_lock = getattr(runtime, "_publication_lock", None)
            if _publication_lock is not None:
                _publication_lock.acquire()
            try:
                try:
                    overrides = getattr(runtime, "_go_target_overrides", None)
                    # The override record is PERSISTED before publication,
                    # so a restart can recover the intent rather than
                    # silently losing it. The in-memory record is the
                    # runtime's own; the persisted record is the durable
                    # copy. They are reconciled: the in-memory record wins
                    # for entries it holds, and the persisted record
                    # supplies the entries the restart lost.
                    persisted_overrides = {}
                    try:
                        from gateway.runtime.capacity_overrides import (
                            load_operator_overrides as _load_overrides,
                        )
                        persisted_overrides = _load_overrides()
                    except Exception:
                        persisted_overrides = {}
                    if persisted_overrides:
                        merged_overrides = dict(persisted_overrides)
                        if isinstance(overrides, dict):
                            merged_overrides.update(overrides)
                        overrides = merged_overrides
                        try:
                            runtime._go_target_overrides = merged_overrides
                        except Exception:
                            pass
                    # A restart loses the process-local override record and
                    # its TTL timers. Before publishing, reconcile the
                    # recorded intent against the caps the authority
                    # actually enforces, so the receipt can never disagree
                    # with the installed caps.
                    if runtime.go_capacity_client is None:
                        runtime.go_capacity_client = _go_authority_client()
                    if runtime.go_operator_client is None:
                        runtime.go_operator_client = _go_operator_authority_client()
                    if isinstance(overrides, dict) and overrides:
                        try:
                            reconcile_go_target_overrides(
                                runtime.go_capacity_client, overrides)
                        except Exception:
                            # Reconciliation never blocks publication: the
                            # publication itself is the authoritative
                            # transition, and its readback is verified.
                            pass
                    publication_kwargs = {
                        "target_overrides": overrides,
                        "client": runtime.go_capacity_client,
                        "operator_client": runtime.go_operator_client,
                    }
                    adaptive_caps = getattr(
                        runtime, "_go_adaptive_target_caps", {})
                    if adaptive_caps:
                        publication_kwargs["adaptive_target_caps"] = adaptive_caps
                    runtime._go_policy_receipt = publish_go_policy_for_generation(
                        published.config, published.generation,
                        **publication_kwargs)
                    # Prune expired entries from the record: they were not
                    # published, and a sweeper firing later must no-op.
                    if isinstance(overrides, dict) and overrides:
                        import time as _time
                        try:
                            now = _time.time()
                        except Exception:
                            now = 0.0
                        for target_id in list(overrides):
                            try:
                                entry = overrides.get(target_id)
                                if (not isinstance(entry, dict) or float(
                                        entry.get("expires_at", 0.0)) <= now):
                                    overrides.pop(target_id, None)
                            except (TypeError, ValueError, AttributeError):
                                try:
                                    overrides.pop(target_id, None)
                                except Exception:
                                    pass
                    # The VERIFIED publication settled every pending override
                    # ambiguity: the sidecar's readback proves the enforced
                    # caps equal the reconciled durable intent, which is
                    # exactly the evidence the transaction contract requires
                    # to retire a RECONCILE_REQUIRED marker. Retire them
                    # under the SAME publication lock (reentrant; ordering
                    # pinned by test_go_policy_publication_ordering.py).
                    # Retirement is bookkeeping, never a publication outcome:
                    # a failure here must not latch a failure for a
                    # publication that already verified its readback.
                    _override_owner = getattr(
                        runtime, "_go_override_lifecycle", None)
                    if _override_owner is not None:
                        try:
                            _override_owner.reconcile_pending()
                        except Exception:
                            pass
                except Exception:
                    runtime._go_policy_receipt = None
                    record("go_policy_publication", "failed", "effect_error")
                else:
                    record("go_policy_publication", "applied")
            finally:
                if _publication_lock is not None:
                    _publication_lock.release()
        else:
            record("go_policy_publication", "not_required")
        try:
            from gateway.runtime.admission_publication import (
                publish_admission_generation,
            )
            publish_admission_generation(
                runtime, published,
                previous_controllers=effect_plan.previous_controllers,
            )
        except Exception:
            record("admission_controller_publication", "failed", "effect_error")
        else:
            record("admission_controller_publication", "applied")
        manager = getattr(published, "credential_manager", None)
        if manager is not None:
            install_external = getattr(
                manager, "_set_external_identity_credentials", None)
            try:
                if not callable(install_external):
                    raise RuntimeError("credential identity validator unavailable")
                install_external(effect_plan.external_credentials)
            except Exception:
                record("credential_identity_policy_activation", "failed",
                       "effect_error")
            else:
                record("credential_identity_policy_activation", "applied")
        else:
            record("credential_identity_policy_activation", "not_required")
        # The candidate passed validation (health snapshot included):
        # now adopt its durable exclusions into the live registry.
        # Post-publication by design -- a rejected candidate never
        # reaches this point, so preparation cannot pollute live
        # state. There is no validated prior state to roll back to after the
        # swap, so effect failures keep the installed generation but are
        # surfaced to the caller and retain the dispatch barrier.
        try:
            from gateway.credentials.health_types import LOAD_CORRUPT
            _loaded, _error, category = effect_plan.activate_health()
            if category == LOAD_CORRUPT:
                record("credential_health_activation", "failed",
                       "corrupt_snapshot")
            else:
                record("credential_health_activation", "applied")
        except Exception as exc:
            record("credential_health_activation", "failed", "effect_error")
            try:
                from gateway.credentials.health import default_registry
                default_registry().note_load_result(
                    0, "activation failed: %s" % type(exc).__name__)
            except Exception:
                pass
        # Publish the administrable route set for the installed
        # generation: a reload that adds an environment makes it
        # administrable (and dispatchable); a reload that removes one
        # retires it so no stale binding stays executable. Disabled
        # states carry forward for retained routes; see
        # sync_known_environments for removal semantics.
        try:
            route_state = effect_plan.route_state
            result = route_state.sync_known_environments(
                effect_plan.known_routes)
            if (not isinstance(result, dict)
                    or set(result.get("known", ()))
                    != set(effect_plan.known_routes)
                    or set(route_state.known_environments())
                    != set(effect_plan.known_routes)):
                record("route_set_synchronization", "failed", "readback_mismatch")
            else:
                record("route_set_synchronization", "applied")
        except Exception:
            record("route_set_synchronization", "failed", "effect_error")

        try:
            from gateway.batch.provider_capacity import (
                ProviderCapacityRegistry,
                publish_batch_provider_capacities,
            )
            batch_owner = getattr(
                getattr(runtime, "batch_runtime_owner", None),
                "provider_capacity", None)
            publish_batch_provider_capacities(
                effect_plan.batch_provider_profiles,
                owner=batch_owner or ProviderCapacityRegistry)
        except Exception:
            record("batch_provider_capacity_publication", "failed",
                   "effect_error")
        else:
            record("batch_provider_capacity_publication", "applied")

        runtime._publication_effects = tuple(outcomes)
        if failures:
            runtime._publication_failure = tuple(failures)
            raise RuntimePublicationError(published.generation,
                                          tuple(failures),
                                          outcomes=tuple(outcomes))
        # Correlate Go-side shadow evidence only after every required effect
        # succeeds and before dispatch readiness is released. This is an
        # opaque tag; the authority does not gate decisions on it.
        _note_gateway_generation(published.generation)
        runtime._publication_failure = ()


def _note_gateway_generation(generation: int) -> None:
    """Best-effort publication of the gateway's opaque correlation tag."""
    try:
        from gateway.runtime.concurrency_mirror import (
            note_gateway_runtime_generation,
        )
        note_gateway_runtime_generation(int(generation))
    except Exception:
        pass
