"""Credential binding and pre-admission identity selection."""
from __future__ import annotations

from typing import Any

from gateway.runtime.context import RequestPlan, RequestResources
from gateway.runtime.coordinator_support import *  # shared protocol helpers


class CoordinatorCredentialBindingMixin:
    def acquire_credential(self, plan: RequestPlan,
                           resources: RequestResources,
                           allow_passthrough: Any = None,
                           selected_credential: Any = None) -> Any:
        """Atomically lease the plan's executable credential into scope.

        Uses the EXECUTABLE target (``plan.target``) when routing has
        bound one -- provider AND account come from the target, never
        from the inbound route alone -- and falls back to the
        route-derived identity only for pre-routing plans. Uses
        ``lease_for_target`` (select + pin + secret under one lock) and
        registers the lease with ``resources`` immediately, so its
        lifetime ends in resource-scope cleanup -- never in a retry or
        error branch. Returns the ``CredentialBinding``.

        Passthrough policy: ``None`` (default) keeps the historical
        fallback only when no credential manager is configured; a
        configured manager with no assignable credential fails closed
        (typed local failure, zero upstream calls) instead of silently
        downgrading. Pass ``True`` explicitly only to reproduce the
        legacy inline fallback during migration; the managed-only policy
        decision itself belongs to validated configuration (P1-02).
        """
        from gateway.credentials.resolution import (
            credential_identity_for,
            default_credential_passthrough_policy,
            ManagedCredentialUnavailable,
            resolve_credential_binding,
            route_account_identity,
        )
        from gateway.credentials.health import default_registry

        generation = plan.generation
        route = getattr(plan, "route", None)
        environment = getattr(route, "environment", "") or ""
        target = getattr(plan, "target", None)
        if target is not None and getattr(target, "provider", ""):
            provider = target.provider
            account = (getattr(target, "account", "")
                       or route_account_identity(environment))
        else:
            provider = (getattr(plan, "route_provider", "")
                        or getattr(plan, "target_provider", ""))
            account = route_account_identity(environment)
        # A declared credential reference on the executable target is an
        # EXECUTABLE binding, not diagnostic metadata: the manager must
        # lease that exact logical credential, never a different one for
        # the same provider/account. Only a bound target carries one --
        # pre-routing plans resolve by provider/account/environment.
        declared_credential_id = str(
            getattr(target, "credential_id", "") or "") if target is not None else ""
        manager = getattr(generation, "credential_manager", None)
        if allow_passthrough is None:
            allow_passthrough = default_credential_passthrough_policy(
                manager_configured=manager is not None,
                legacy_allowed=bool(getattr(
                    getattr(generation, "config", None),
                    "allow_legacy_credential_passthrough", False)),
            )
        # Fail fast on an exhausted/invalid credential: zero upstream
        # contact. The resolution layer re-checks after lease selection;
        # this pre-check covers the env-var path before any dispatch.
        if manager is None:
            try:
                _identity = credential_identity_for(
                    environment,
                    getattr(getattr(generation, "config", None),
                            "provider_id", ""))
                _ok, _state, _detail = default_registry().dispatchable(
                    _identity)
                if not _ok:
                    raise ManagedCredentialUnavailable(
                        f"credential {_identity} is {_state}: {_detail}"
                    )
            except ManagedCredentialUnavailable:
                raise
            except Exception as exc:
                # Health-lookup FAILURE (not an unobserved identity,
                # which returns ok=True): managed-only routes fail
                # closed on unknown health; other environments follow
                # the explicit degraded-operation policy (proceed
                # without health evidence -- the resolution layer
                # re-checks after lease selection).
                from gateway.credentials.resolution import (
                    MANAGED_ONLY_ENVIRONMENTS as _STRICT_ENVS)
                if environment in _STRICT_ENVS:
                    raise ManagedCredentialUnavailable(
                        "credential health unknown for environment "
                        "%r, failing closed: %s" % (
                            environment, type(exc).__name__)) from exc
                pass
        if manager is not None:
            from gateway.credentials.resolution import CredentialBinding
            select = getattr(manager, "select", None)
            lease_selected = getattr(manager, "_lease_for_selection", None)
            if not callable(select) or not callable(lease_selected):
                # Compatibility for credential-manager implementations that
                # expose only the established atomic lease_for_target API.
                # The live CredentialManager supports selection/revalidation;
                # this path also keeps explicit passthrough policy intact.
                # The declared reference is still FORWARDED: a legacy
                # manager that cannot enforce it fails closed (typed
                # ManagedCredentialUnavailable) instead of silently leasing
                # a different credential for the same provider/account.
                binding = resolve_credential_binding(
                    manager, provider, account, environment,
                    getattr(getattr(generation, "config", None),
                            "provider_id", ""),
                    allow_passthrough=allow_passthrough,
                    credential_id=declared_credential_id,
                )
            else:
                if selected_credential is None:
                    # Direct coordinator callers (for example administrative
                    # probes) may not have an admission step. Select now; the
                    # request path passes its pre-admission selection explicitly
                    # and revalidates that exact version after waiting. A
                    # declared credential reference binds selection to that
                    # exact lineage.
                    selected_credential = select(
                        provider, account,
                        credential_id=declared_credential_id)
                if selected_credential is None:
                    # Preserve the configured passthrough policy when no
                    # managed credential is assignable; normal production
                    # requests still fail closed unless explicitly enabled.
                    # The declared reference is forwarded: the manager owns
                    # reference enforcement, not the coordinator.
                    binding = resolve_credential_binding(
                        manager, provider, account, environment,
                        getattr(getattr(generation, "config", None),
                                "provider_id", ""),
                        allow_passthrough=allow_passthrough,
                        credential_id=declared_credential_id,
                    )
                else:
                    lease = lease_selected(selected_credential)
                    if lease is None:
                        raise ManagedCredentialUnavailable(
                            "selected credential changed or became unavailable while "
                            "waiting for admission"
                        )
                    identity = selected_credential.credential_id
                    try:
                        _ok, _state, _detail = default_registry().dispatchable(
                            identity,
                            credential_version=selected_credential.version)
                    except Exception:
                        lease.release()
                        raise ManagedCredentialUnavailable(
                            "credential health could not be checked"
                        )
                    if not _ok:
                        lease.release()
                        raise ManagedCredentialUnavailable(
                            f"credential {identity} is {_state}: {_detail}"
                        )
                    try:
                        secret = lease.secret().reveal()
                    except Exception:
                        lease.release()
                        raise
                    binding = CredentialBinding(
                        mode="managed", lease=lease, secret=secret,
                        credential_health_identity=identity)
        else:
            binding = resolve_credential_binding(
                manager,
                provider,
                account,
                environment,
                getattr(getattr(generation, "config", None),
                        "provider_id", ""),
                allow_passthrough=allow_passthrough,
                credential_id=declared_credential_id,
            )
        if binding.lease is not None:
            try:
                resources.register_lease(binding.lease)
            except Exception:
                # The scope was already closed (or registration itself
                # broke): the live lease must not escape unowned. Release
                # is idempotent, so scope cleanup stays safe too.
                binding.lease.release()
                raise
        return binding

    def select_credential_for_admission(self, plan: RequestPlan) -> tuple[str, Any]:
        """Select a stable credential identity without acquiring a lease.

        This runs before admission so queued requests own no secret or lease.
        The returned managed record is only a nonsecret selection token; the
        exact version is revalidated and leased after admission.
        """
        from gateway.credentials.resolution import (
            credential_identity_for, route_account_identity,
        )
        generation = plan.generation
        route = getattr(plan, "route", None)
        environment = getattr(route, "environment", "") or ""
        target = getattr(plan, "target", None)
        if target is not None and getattr(target, "provider", ""):
            provider = target.provider
            account = (getattr(target, "account", "")
                       or route_account_identity(environment))
        else:
            provider = (getattr(plan, "route_provider", "")
                        or getattr(plan, "target_provider", ""))
            account = route_account_identity(environment)
        manager = getattr(generation, "credential_manager", None)
        if manager is not None:
            declared_credential_id = str(
                getattr(target, "credential_id", "") or "") if target is not None else ""
            record = manager.select(
                provider, account, credential_id=declared_credential_id)
            return (getattr(record, "credential_id", "") if record else "",
                    record)
        provider_id = getattr(getattr(generation, "config", None),
                              "provider_id", "")
        return credential_identity_for(environment, provider_id), None

