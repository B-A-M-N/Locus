from __future__ import annotations

import copy
import inspect
import json
import time
from dataclasses import dataclass, is_dataclass, replace
from typing import Any, Optional

from gateway.runtime.context import (
    RequestPlan, RequestResources, RuntimeGeneration, new_logical_request_id,
)
from gateway.runtime.capacity_authority import (
    CapacityBinding, configured_default_mode, gateway_worker_id,
    resolve_capacity_mode,
)
from gateway.runtime.coordinator_support import *  # shared protocol helpers
from gateway.runtime.coordinator_support import _attempt_category
from gateway.runtime.coordinator_credential_binding import (
    CoordinatorCredentialBindingMixin,
)
from gateway.runtime.coordinator_retry_admission import (
    CAPACITY_REASONS as _CAPACITY_REASONS,
    RETRY_DECISION_FOR_ABANDON_CODE as _RETRY_DECISION_FOR_ABANDON_CODE,
    reenter_for_retry,
)
from decimal import Decimal as _Decimal
import json as _json

from gateway.accounting.pricing import lookup_exact
from gateway.context.characterization import characterize_request_context
from gateway.router.affinity import (
    CacheAffinityCandidate,
    CacheAffinityTarget,
    affinity_enabled,
    default_locality_store,
    default_store,
    session_key_digest,
)
from gateway.router.cache_economics import (
    CacheOptimizationPolicy,
    CachePricingRates,
    evaluate_candidate_optimization,
    evaluate_migration_decision,
    score_candidate,
)
from gateway.router.cache_evidence import (
    CacheDestinationIdentity,
    canonical_credential_cache_scope,
)
from gateway.runtime.concurrency_mirror import get_mirror, note_python_decision

class CoordinatorCredentialsMixin(CoordinatorCredentialBindingMixin):
    # Compatibility aliases; retry admission owns the canonical policy.
    _CAPACITY_REASONS = _CAPACITY_REASONS
    _RETRY_DECISION_FOR_ABANDON_CODE = _RETRY_DECISION_FOR_ABANDON_CODE





    def bind_executable_plan(self, plan: RequestPlan, body: bytes,
                             raw_model: Any, route_model: str,
                             method: str,
                             session_id: Any = "") -> Any:
        """Enforce model scope, resolve the executable target, bind it.

        Runs after the body is read but before admission: a denied or
        unroutable request must not consume a queue slot or contact the
        upstream. Returns ``("ok", new_plan, new_body, new_route_model,
        served_model)`` or ``("error", status, code, message)`` with the
        legacy path's exact mapping. The plan is immutable: binding
        returns a NEW plan, the inbound plan is untouched.
        """
        from gateway.security.auth import PrincipalError

        handler = self.handler
        handler_config = getattr(handler, "config", None)
        generation_config = getattr(
            getattr(plan, "generation", None), "config", None)
        if generation_config is None:
            generation_config = handler_config
        chars_per_token = getattr(
            generation_config, "chars_per_token",
            getattr(handler_config, "chars_per_token", 3.5))
        try:
            if self.application is not None:
                handler._authorize_model(
                    plan.principal, raw_model, route_model, method,
                    access_policy=getattr(plan, "access_policy", None),
                    config=generation_config)
            else:
                handler._authorize_model(
                    plan.principal, raw_model, route_model, method)
        except PrincipalError as exc:
            return ("error", exc.status, exc.code, str(exc))
        service = getattr(plan.generation, "accounting_service", None)
        strict_accounting = (
            getattr(service, "budget_mode", "") == "enforce"
            or getattr(service, "_strict_unpriced", False)
        )
        effective_path = (
            getattr(getattr(plan, "target", None), "forwarded_path", "")
            or getattr(getattr(plan, "route", None), "forwarded_path", "")
            or getattr(handler, "path", "")
            or ""
        )
        from gateway.providers.execution import (
            intent_for,
            is_non_billable_metadata_request,
        )
        req_intent = intent_for(
            method, effective_path,
            provider=str(getattr(plan, "route_provider", "") or ""))
        is_metadata = is_non_billable_metadata_request(method, effective_path, body)
        if not route_model and strict_accounting and not is_metadata:
            return ("error", 422, "MISSING_MODEL", "inference request with no resolvable model rejected under enforced accounting")

        router = getattr(plan.generation, "model_router", None)
        permissions = getattr(plan, "access_policy", None)
        if permissions is None:
            permissions = plan.principal.permissions
        from gateway.security.authorization import (
            EffectiveAccessPolicy,
        )
        if isinstance(permissions, EffectiveAccessPolicy):
            permissions = replace(
                permissions,
                requested_models=tuple(value for value in (raw_model, route_model)
                                       if value),
            )
        elif not any(
                token.startswith(("provider:", "account:", "model:"))
                for token in permissions):
            # Preserve the legacy router's unscoped-principal convention for
            # ordinary credentials. Application keys always carry the typed
            # deny-by-default policy above.
            permissions = None
        from gateway.router.execution import (
            apply_target_model,
            check_provider_schema_compatibility,
            context_requirement,
            request_requirements,
        )

        req_features, _ = request_requirements(body)
        context = context_requirement(body, chars_per_token)
        if router is None or not route_model:
            effective_provider = getattr(plan, "route_provider", "")
            if not effective_provider:
                config = generation_config
                env = getattr(getattr(plan, "route", None), "environment", "")
                if config is not None and env:
                    try:
                        from gateway.config import route_provider as _resolve_route_provider
                        effective_provider = _resolve_route_provider(config, env)
                    except Exception:
                        pass
                if not effective_provider:
                    effective_provider = getattr(getattr(plan, "route", None), "provider", "")
            if is_dataclass(plan):
                updated_plan = replace(
                    plan,
                    route_model=route_model or plan.route_model,
                    target_model=route_model or plan.target_model,
                    upstream_model_id=route_model or plan.upstream_model_id,
                    target_provider=effective_provider or plan.target_provider,
                    is_metadata=is_metadata,
                )
            else:
                updated_plan = copy.copy(plan)
                updated_plan.route_model = route_model or getattr(plan, "route_model", "")
                updated_plan.target_model = route_model or getattr(plan, "target_model", "")
                updated_plan.upstream_model_id = route_model or getattr(plan, "upstream_model_id", "")
                updated_plan.target_provider = effective_provider or getattr(plan, "target_provider", "")
                updated_plan.is_metadata = is_metadata
            return ("ok", updated_plan, body, route_model, route_model)
        direct_mode = (
            getattr(generation_config, "direct_model_mode", "strict")
            or "strict"
        )
        if (
            direct_mode == "provider_passthrough"
            and not self._is_router_alias(router, route_model)
            and not self._is_registered_model(router, route_model)
        ):
            # Unregistered explicit model in passthrough mode: bind it to
            # the already-authorized inbound provider. Registered models
            # and aliases always use strict registry resolution below so a
            # passthrough request can never override a declared target.
            try:
                policy_ceiling = router.policy_context_limit
            except Exception as exc:
                # A required policy that cannot be read must not
                # silently lift the restriction: reject instead.
                return (
                    "error", 500, "routing_unavailable",
                    f"routing policy unavailable for {route_model!r}: "
                    f"{type(exc).__name__}",
                )
            return self._bind_direct_provider_target(
                plan, body, route_model, permissions,
                req_features=req_features, context=context,
                is_metadata=is_metadata, session_id=session_id,
                policy_context_limit=policy_ceiling,
            )
        # Cache-affinity preference (opt-in, preference-only): look up the
        # previously bound target for this authenticated principal and
        # session, if affinity is enabled and a session was supplied. The
        # hint reorders router candidates only; every candidate still runs
        # the full permission/capability/context/budget/health pipeline.
        affinity_hint = None
        store = None
        prefix_char = None
        predictions_by_model = {}
        cache_scores = None
        sid = (session_id or getattr(plan, "session_id", "")) or ""
        principal_name = getattr(plan.principal, "name", "") or ""
        principal_auth = getattr(plan.principal, "authenticated", None)
        cache_opt_mode = str(
            getattr(getattr(plan, "generation", None), "cache_optimization_mode", None)
            or getattr(generation_config, "cache_optimization_mode", "observe")
            or "observe"
        ).strip().lower()
        cache_opt_objective = str(
            getattr(getattr(plan, "generation", None), "cache_optimization_objective", None)
            or getattr(generation_config, "cache_optimization_objective", "balanced")
            or "balanced"
        ).strip().lower()

        # LOC-R31-001..006: Characterize context and evaluate comparative locality
        # + real economic inputs + migration hysteresis BEFORE routing.
        predictions_by_dest = {}
        try:
            if cache_opt_mode != "disabled" and affinity_enabled() and sid:
                # LOC-R32-006: Immediately cancel any pending/claimed preservation
                # intent when the application session resumes.
                _pres_ctrl = getattr(getattr(plan, "generation", None), "preservation_controller", None)
                if _pres_ctrl is not None and hasattr(_pres_ctrl, "on_session_resumed"):
                    try:
                        _pres_ctrl.on_session_resumed(session_key_digest(sid))
                    except Exception:
                        pass
                store = default_store()
                remembered = store.recall_for_route(
                    principal_name=principal_name, provider="",
                    account="", model_key=route_model,
                    client_session_id=sid)
                if remembered is not None:
                    affinity_hint = (remembered.provider, remembered.account,
                                     remembered.registry_model or remembered.model_id)
                if principal_auth is True:
                    body_obj = (
                        _json.loads(body.decode("utf-8"))
                        if isinstance(body, (bytes, bytearray))
                        else None
                    )
                    if isinstance(body_obj, dict):
                        prefix_char = characterize_request_context(
                            body_obj,
                            principal_id=principal_name,
                            protocol=str(req_intent or "chat_completions"),
                            session_id=sid,
                        )
                        sess_digest = session_key_digest(sid)
                        cp_digests = prefix_char.checkpoint_digests
                        cp_tokens = tuple(
                            cp.cumulative_tokens for cp in prefix_char.prefix_checkpoints
                        )
                        loc_store = default_locality_store()
                        cand_models = [route_model]
                        aliases = getattr(router, "_aliases", None)
                        if aliases is not None and self._is_router_alias(router, route_model):
                            # LOC-R32-003: Evaluate economic optimization and migration
                            # strictly over candidates passing the full resolver eligibility pipeline.
                            if hasattr(router, "eligible_candidate_ids"):
                                elig = router.eligible_candidate_ids(
                                    route_model,
                                    permissions=permissions,
                                    required_features=req_features,
                                    context_tokens=(context.total_upper_bound if context is not None else None),
                                )
                                cand_models = elig if elig else list(aliases.candidates(route_model))
                            else:
                                cand_models = list(aliases.candidates(route_model))
                        registry = getattr(router, "_registry", None)
                        price_table = (
                            getattr(router, "_price_table", None)
                            or getattr(getattr(plan, "generation", None), "price_table", None)
                        )
                        controllers = getattr(getattr(plan, "generation", None), "controllers", None) or {}
                        expected_out = (
                            min(max(int(context.reserved_output_tokens), 64), 4096)
                            if context is not None and getattr(context, "reserved_output_tokens", 0) > 0
                            else 256
                        )
                        cred_manager = getattr(getattr(plan, "generation", None), "credential_manager", None)

                        def _resolve_cred_scope(prov: str, acct: str, declared_cid: str) -> str:
                            if cred_manager is not None and prov and acct:
                                try:
                                    rec = cred_manager.select(
                                        prov, acct, credential_id=declared_cid or ""
                                    )
                                    if rec is not None:
                                        return canonical_credential_cache_scope(
                                            getattr(rec, "credential_id", ""),
                                            getattr(rec, "version", ""),
                                        )
                                except Exception:
                                    return ""
                            return canonical_credential_cache_scope(declared_cid, "")

                        dest_by_model = {}
                        for m_id in cand_models:
                            spec = None
                            if registry is not None and hasattr(registry, "get"):
                                try:
                                    spec = registry.get(m_id)
                                except Exception:
                                    spec = None
                            env_name = str(getattr(spec, "environment", "") or getattr(plan.route, "environment", "") or "")
                            prov_name = str(getattr(spec, "provider", "") or "")
                            acct_name = str(getattr(spec, "account", "") or "")
                            up_model = str(getattr(spec, "upstream_model_id", "") or getattr(spec, "model_id", "") or m_id)
                            decl_cid = str(getattr(spec, "credential_id", "") or "")
                            cred_scope = _resolve_cred_scope(prov_name, acct_name, decl_cid)
                            dest = CacheDestinationIdentity(
                                environment=env_name,
                                provider=prov_name,
                                account=acct_name,
                                registry_model=m_id,
                                upstream_model=up_model,
                                credential_cache_scope=cred_scope,
                            )
                            dest_by_model[m_id] = dest
                            preds = loc_store.predict_for_lineage(
                                principal_id=principal_name,
                                session_digest=sess_digest,
                                model_id=up_model,
                                checkpoint_digests=cp_digests,
                                checkpoint_tokens=cp_tokens,
                                estimated_input_tokens=prefix_char.estimated_input_tokens,
                                provider=prov_name,
                                account=acct_name,
                                credential_cache_scope=cred_scope,
                            )
                            if not preds and up_model != m_id:
                                preds = loc_store.predict_for_lineage(
                                    principal_id=principal_name,
                                    session_digest=sess_digest,
                                    model_id=m_id,
                                    checkpoint_digests=cp_digests,
                                    checkpoint_tokens=cp_tokens,
                                    estimated_input_tokens=prefix_char.estimated_input_tokens,
                                    provider=prov_name,
                                    account=acct_name,
                                    credential_cache_scope=cred_scope,
                                )
                            if preds:
                                predictions_by_model[m_id] = preds[0]
                                predictions_by_dest[dest.canonical_key()] = preds[0]

                        if cache_opt_mode == "active" and len(cand_models) > 1 and (predictions_by_model or price_table is not None):
                            opt_pol = CacheOptimizationPolicy(
                                mode="active", objective=cache_opt_objective,
                            )
                            opts_by_model = {}
                            for m_id in cand_models:
                                dest = dest_by_model[m_id]
                                pr = predictions_by_dest.get(dest.canonical_key()) or predictions_by_model.get(m_id)
                                rates = None
                                if price_table is not None:
                                    p_obj = None
                                    # Exact (provider, model) lookup: never
                                    # cross-provider (LOC-R35-009).
                                    res = lookup_exact(price_table, dest.provider, dest.upstream_model)
                                    if getattr(res, "priced", False) and hasattr(res, "price"):
                                        p_obj = res.price
                                    elif p_obj is None and hasattr(price_table, "get"):
                                        p_obj = price_table.get(m_id) or price_table.get(dest.upstream_model)
                                    if p_obj is not None:
                                        in_r = _Decimal(str(getattr(p_obj, "input_rate", getattr(p_obj, "input_cost_per_token", 0)) or 0))
                                        out_r = _Decimal(str(getattr(p_obj, "output_rate", getattr(p_obj, "output_cost_per_token", 0)) or 0))
                                        cr_r = getattr(p_obj, "cached_input_rate", getattr(p_obj, "cache_read_rate", None))
                                        cw_r = getattr(p_obj, "cache_write_rate", None)
                                        rates = CachePricingRates(
                                            input_per_token=in_r,
                                            cache_read_per_token=_Decimal(str(cr_r)) if cr_r is not None else in_r,
                                            cache_write_per_token=_Decimal(str(cw_r)) if cw_r is not None else in_r,
                                            output_per_token=out_r,
                                        )
                                queue_s = 0.0
                                perf_est = None
                                ctl = controllers.get(dest.environment) or controllers.get(dest.provider)
                                if ctl is not None:
                                    try:
                                        perf_fn = getattr(ctl, "performance_estimate", None)
                                        if callable(perf_fn):
                                            perf_est = perf_fn(dest.upstream_model)
                                        q_wait_ms = getattr(ctl, "estimated_queue_wait_ms", None)
                                        if callable(q_wait_ms):
                                            queue_s = max(0.0, float(q_wait_ms(dest.upstream_model) or 0.0) / 1000.0)
                                        elif hasattr(ctl, "queue_depth"):
                                            qd = ctl.queue_depth() if callable(ctl.queue_depth) else int(ctl.queue_depth or 0)
                                            queue_s = max(0.0, float(qd) * 0.25)
                                    except Exception:
                                        queue_s = 0.0
                                opts_by_model[m_id] = evaluate_candidate_optimization(
                                    target_id=m_id,
                                    input_tokens=prefix_char.estimated_input_tokens,
                                    expected_output_tokens=expected_out,
                                    expected_reusable_tokens=(
                                        pr.expected_reusable_tokens if pr is not None else 0.0
                                    ),
                                    evidence_confidence=(
                                        pr.confidence if pr is not None else 0.0
                                    ),
                                    queue_seconds=queue_s,
                                    rates=rates,
                                    perf=perf_est,
                                )
                            opts = list(opts_by_model.values())
                            ref_lat = max(0.001, max(c.expected_completion_seconds for c in opts))
                            priced_costs = [
                                float(c.expected_inference_cost) + float(c.expected_future_migration_cost or 0)
                                for c in opts
                                if c.expected_inference_cost is not None
                            ]
                            ref_cost = max(priced_costs) if priced_costs else None
                            raw_scores = {
                                c.target_id: score_candidate(
                                    c, policy=opt_pol, ref_latency_s=ref_lat, ref_cost_usd=ref_cost
                                )
                                for c in opts
                            }
                            # LOC-R31-003: Enforce live migration hysteresis when a remembered
                            # warm incumbent is in the candidate set.
                            incumbent_model = (
                                affinity_hint[2]
                                if isinstance(affinity_hint, tuple) and len(affinity_hint) >= 3
                                else ""
                            )
                            if incumbent_model and incumbent_model in opts_by_model:
                                best_model = min(raw_scores.keys(), key=lambda k: raw_scores[k])
                                if best_model != incumbent_model:
                                    mig = evaluate_migration_decision(
                                        current=opts_by_model[incumbent_model],
                                        proposed=opts_by_model[best_model],
                                        current_target_eligible=True,
                                        policy=opt_pol,
                                    )
                                    if not mig.migrate:
                                        raw_scores[incumbent_model] = min(raw_scores.values()) - 1e-6
                            cache_scores = raw_scores
        except Exception:
            affinity_hint = None
            store = None
            cache_scores = None
        routed = self.resolve_execution(
            router=router,
            requested_model=route_model,
            permissions=permissions,
            inbound_environment=getattr(plan.route, "environment", ""),
            routing_mode=getattr(generation_config, "routing_mode", "provider_routes"),
            required_features=req_features,
            context_tokens=(context.total_upper_bound if context is not None else None),
            affinity_hint=affinity_hint,
            adapter_features_for=(
                self._passthrough_adapter_features_for(plan)
                if direct_mode == "provider_passthrough"
                and not self._is_router_alias(router, route_model)
                else None
            ),
            cache_scores=cache_scores,
        )
        if routed[0] != "ok":
            _, status, code, message = routed
            return ("error", status, code, message)
        decision = routed[1]
        # The schema check asks the adapter dispatch would use: the
        # shared selector binds it for the routed (provider,
        # environment), so validation and dispatch cannot disagree.
        from gateway.router.adapter_selection import select_adapter_for_target
        schema_adapter = select_adapter_for_target(
            getattr(plan, "generation", None),
            getattr(decision.target, "provider", "") or "",
            getattr(decision.target, "environment", "") or "")
        schema_refusal = check_provider_schema_compatibility(
            body, schema_adapter)
        if schema_refusal is not None:
            status, code, message = schema_refusal
            return ("error", status, code, message)
        bound = self.bind_executable_target(plan, decision)
        bound = replace(bound, context_requirement=context)
        bound = replace(bound,
                        affinity_action=getattr(decision, "affinity_action", "") or "",
                        affinity_detail=getattr(decision, "affinity_detail", "") or "")
        # Carry the session for downstream derivation. Prepare an immutable
        # successful-affinity candidate, but leave publication to terminal
        # settlement after validated execution and delivery.
        sid = (session_id or getattr(plan, "session_id", "")) or ""
        if sid:
            bound = replace(bound, session_id=sid)
        try:
            if store is not None and affinity_enabled():
                target = getattr(decision, "target", None)
                if sid and target is not None:
                    candidate = CacheAffinityCandidate(
                        principal_name=(
                            getattr(plan.principal, "name", "") or ""),
                        model_key=route_model,
                        client_session_id=sid,
                        target=CacheAffinityTarget(
                            provider=getattr(target, "provider", "") or "",
                            account=getattr(target, "account", "") or "",
                            model_id=getattr(target, "model_id", "") or "",
                            registry_model=getattr(target, "registry_model", "")
                            or getattr(decision, "served_model", "") or ""))
                    bound = replace(bound, affinity_candidate=candidate)
                    # LOC-R32-001: Pin the pre-routing prefix characterization and
                    # the ACTUAL chosen destination's credential-scoped cache prediction
                    # ONLY (no model-only fallback that could cross credentials/accounts).
                    chosen_reg = str(
                        getattr(target, "registry_model", "")
                        or getattr(decision, "served_model", "")
                        or getattr(target, "model_id", "")
                        or route_model
                    )
                    chosen_prov = str(getattr(target, "provider", "") or "")
                    chosen_acct = str(getattr(target, "account", "") or "")
                    chosen_decl_cid = str(getattr(target, "credential_id", "") or "")
                    chosen_cred_scope = canonical_credential_cache_scope(chosen_decl_cid, "")
                    cred_mgr = getattr(getattr(plan, "generation", None), "credential_manager", None)
                    if cred_mgr is not None and chosen_prov and chosen_acct:
                        try:
                            rec = cred_mgr.select(
                                chosen_prov, chosen_acct, credential_id=chosen_decl_cid or ""
                            )
                            if rec is not None:
                                chosen_cred_scope = canonical_credential_cache_scope(
                                    getattr(rec, "credential_id", ""),
                                    getattr(rec, "version", ""),
                                )
                        except Exception:
                            chosen_cred_scope = ""
                    chosen_dest = CacheDestinationIdentity(
                        environment=str(getattr(target, "environment", "") or getattr(plan.route, "environment", "") or ""),
                        provider=chosen_prov,
                        account=chosen_acct,
                        registry_model=chosen_reg,
                        upstream_model=str(getattr(target, "model_id", "") or chosen_reg),
                        credential_cache_scope=chosen_cred_scope,
                    )
                    chosen_pred = predictions_by_dest.get(chosen_dest.canonical_key())
                    bound = replace(
                        bound,
                        prefix_characterization=prefix_char,
                        cache_prediction=chosen_pred,
                    )
        except Exception:
            pass
        target_model_id = getattr(decision.target, "model_id", "") or ""
        if target_model_id:
            if req_intent != "gemini":
                body, _ = apply_target_model(body, target_model_id)
            route_model = target_model_id
        return ("ok", bound, body, route_model, decision.served_model)

    @staticmethod
    def _is_router_alias(router: Any, route_model: str) -> bool:
        """Whether the router declares the requested model as an alias.

        Fail-closed: an indeterminate alias table raises a typed
        routing error instead of returning False, which would
        misclassify the request as an unregistered direct model in
        passthrough mode.
        """
        from gateway.router.errors import RoutingError
        check = getattr(router, "is_alias", None)
        if callable(check):
            try:
                return bool(check(route_model))
            except RoutingError:
                raise
            except Exception as exc:
                raise RoutingError(
                    f"alias membership indeterminate for "
                    f"{route_model!r}: {type(exc).__name__}"
                ) from exc
        aliases = getattr(router, "_aliases", None)
        has = getattr(aliases, "has", None)
        if callable(has):
            try:
                return bool(has(route_model))
            except RoutingError:
                raise
            except Exception as exc:
                raise RoutingError(
                    f"alias membership indeterminate for "
                    f"{route_model!r}: {type(exc).__name__}"
                ) from exc
        raise RoutingError(
            f"router exposes no alias membership interface for "
            f"{route_model!r}"
        )

    @staticmethod
    def _is_registered_model(router: Any, route_model: str) -> bool:
        """Whether the requested model has a declared registry entry.

        Fail-closed like :meth:`_is_router_alias`: an unreadable
        registry must reject the request, never masquerade as an
        unregistered direct model.
        """
        from gateway.router.errors import RoutingError
        check = getattr(router, "is_registered_model", None)
        if callable(check):
            try:
                return bool(check(route_model))
            except RoutingError:
                raise
            except Exception as exc:
                raise RoutingError(
                    f"registry membership indeterminate for "
                    f"{route_model!r}: {type(exc).__name__}"
                ) from exc
        # Compatibility with legacy router test doubles only. The production
        # Router exposes the membership contract above, keeping request
        # binding out of its private registry state.
        registry = getattr(router, "_registry", None)
        has = getattr(registry, "has", None)
        if not callable(has):
            raise RoutingError(
                f"router exposes no registry membership interface for "
                f"{route_model!r}"
            )
        try:
            return bool(has(route_model))
        except RoutingError:
            raise
        except Exception as exc:
            raise RoutingError(
                f"registry membership indeterminate for "
                f"{route_model!r}: {type(exc).__name__}"
            ) from exc

    def _passthrough_adapter_features_for(self, plan: RequestPlan) -> Any:
        """Build a (provider, environment) adapter feature lookup.

        Delegates to the one shared adapter-selection order
        (:mod:`gateway.router.adapter_selection`) so unknown model-level
        claims are checked against the exact adapter that will execute
        the same binding. An unresolvable binding yields an empty
        feature set, which keeps unknown claims rejected.
        """
        from gateway.router.adapter_selection import (
            adapter_features_lookup,
        )

        return adapter_features_lookup(
            getattr(plan, "generation", None))

    @staticmethod
    def _passthrough_adapter_for_provider(
        plan: RequestPlan, provider: str, environment: str,
    ) -> Any:
        """Select the bound adapter for one passthrough target provider."""
        from gateway.router.adapter_selection import (
            select_adapter_for_target,
        )

        return select_adapter_for_target(
            getattr(plan, "generation", None), provider, environment)

    def _bind_direct_provider_target(
        self, plan: RequestPlan, body: bytes, route_model: str,
        permissions: Any, *, req_features: Any = (),
        context: Any = None, is_metadata: bool = False,
        session_id: Any = "", policy_context_limit: Any = None,
    ) -> Any:
        """Bind an unregistered explicit model to its authorized inbound provider.

        Ordered enforcement for ``provider_passthrough`` direct models:

        1. Client and requested model are already authorized by
           ``_authorize_model`` (the caller); the inbound provider/account
           comes only from the selected route, never from client input.
        2. The executable target is built from the pinned inbound
           environment (provider, account identity, roots, paths) with the
           requested model id. No cross-environment or client-supplied
           provider/account binding is possible by construction.
        3. The executable provider/account/model is reauthorized against
           the principal's scopes (inbound authorization alone is not
           enough), exactly as the strict path rechecks its target.
        4. Feature preservation is verified against the exact adapter
           dispatch will use (the shared selector, never a second
           reconstruction): when it preserves every requested feature the
           unknown model-level claim proceeds; an adapter gap — or a
           feature-demanding request with no bound adapter at all — is a
           422 rejection with zero upstream dispatch. A feature-free
           request with no adapter keeps the legacy verbatim contract.
        5. The route-policy context ceiling applies to direct requests
           exactly as in strict evaluation; an unknown model window stays
           unknown rather than inventing a restrictive limit.
        6. Provider schema compatibility is validated pre-dispatch.
        7. Budget, credential, admission, and execution controls run
           downstream on the bound target, unchanged: this step only binds
           identity, it never prices, leases, or admits.

        Returns the legacy ``("ok", ...)`` / ``("error", ...)`` tuple.
        """
        from gateway.router.errors import NoCapabilityMatchError  # noqa: F401
        from gateway.router.execution import (
            apply_target_model,
            check_provider_schema_compatibility,
        )
        from gateway.router.policy import RouteTarget
        from gateway.router.resolver import RoutingDecision
        from gateway.security.auth import AuthorizationDenied
        from gateway.security.authorization import authorize_scope

        handler = self.handler
        del handler  # identity and config come from the pinned plan only
        inbound_environment = getattr(
            getattr(plan, "route", None), "environment", "") or ""
        generation = getattr(plan, "generation", None)
        generation_config = getattr(generation, "config", None)
        provider = getattr(plan, "route_provider", "") or ""
        if not provider and generation_config is not None \
                and inbound_environment:
            try:
                from gateway.config import route_provider as _resolve_route_provider
                provider = _resolve_route_provider(
                    generation_config, inbound_environment) or ""
            except Exception:
                provider = ""
        if not provider:
            provider = getattr(
                getattr(plan, "route", None), "provider", "") or ""
        if not provider:
            return (
                "error", 500, "gateway_configuration_error",
                "no provider bound for environment "
                f"{inbound_environment!r}",
            )
        from gateway.credentials.resolution import route_account_identity
        account = route_account_identity(inbound_environment) or ""
        route = getattr(plan, "route", None)
        target = RouteTarget(
            provider=provider,
            account=account,
            model_id=route_model,
            environment=inbound_environment,
            upstream_root=getattr(route, "upstream_root", "") or "",
            forwarded_path=getattr(route, "forwarded_path", "") or "",
            credential_id="",
            registry_model="",
        )
        if inbound_environment \
                and target.environment != inbound_environment:
            return (
                "error", 403, "cross_environment_fallback_denied",
                "direct model target leaves the inbound environment "
                f"{inbound_environment!r}",
            )
        try:
            if permissions is not None and not authorize_scope(
                permissions,
                provider=provider,
                account=account,
                environment=inbound_environment,
                model=route_model,
                account_aliases=(
                    (inbound_environment,) if inbound_environment else ()),
                model_aliases=(),
            ):
                raise AuthorizationDenied(
                    f"executable target {provider}/{account}/"
                    f"{route_model} is not permitted for this client"
                )
        except AuthorizationDenied as exc:
            return ("error", exc.status, exc.code, str(exc))
        adapter = self._passthrough_adapter_for_provider(
            plan, provider, inbound_environment)
        if adapter is None:
            demanded = tuple(req_features or ())
            if demanded:
                # No bound adapter means no verifiable preservation
                # contract: a request demanding streaming, tools,
                # reasoning, structured output, or multimodal input
                # cannot be proven safe to forward, so it is rejected
                # before admission instead of silently downgraded.
                # A feature-free body keeps the legacy verbatim
                # (byte-preserving) contract.
                return (
                    "error", 422, "model_requirements_unsatisfied",
                    f"direct model {route_model!r} requires features "
                    f"{sorted(demanded)} but no provider adapter is "
                    f"bound for provider {provider!r}; refusing "
                    "instead of silently degrading",
                )
        else:
            try:
                adapter_capabilities = adapter.capabilities()
            except Exception as exc:
                return (
                    "error", 500, "provider_unavailable",
                    f"provider {provider!r} adapter did not supply "
                    f"capabilities: {type(exc).__name__}",
                )
            canonical = self._canonical_request_for_feature_gate(
                body, route_model)
            try:
                from gateway.providers.capabilities import (
                    check_feature_request,
                )
                check_feature_request(adapter_capabilities, canonical)
            except Exception as exc:
                from gateway.providers.types import (
                    AdapterCapabilitiesError,
                )
                if not isinstance(exc, AdapterCapabilitiesError):
                    raise
                return (
                    "error", 422, "model_requirements_unsatisfied", str(exc),
                )
        if (policy_context_limit is not None and context is not None):
            try:
                need = context.total_upper_bound
            except Exception:
                need = None
            if (need is not None and need > policy_context_limit):
                # Same ceiling the strict path enforces via the router
                # policy; an unknown model window stays unknown and is
                # not invented here.
                return (
                    "error", 422, "model_requirements_unsatisfied",
                    f"required context {need} exceeds policy window "
                    f"{policy_context_limit}",
                )
        schema_refusal = check_provider_schema_compatibility(body, adapter)
        if schema_refusal is not None:
            status, code, message = schema_refusal
            return ("error", status, code, message)
        decision = RoutingDecision(
            requested_model=route_model,
            served_model=route_model,
            target=target,
            reason="direct_provider_passthrough",
            context_capacity="unknown",
        )
        bound = self.bind_executable_target(plan, decision)
        bound = replace(
            bound, context_requirement=context, is_metadata=is_metadata)
        sid = (session_id or getattr(plan, "session_id", "")) or ""
        if sid:
            bound = replace(bound, session_id=sid)
        target_model_id = getattr(decision.target, "model_id", "") or ""
        if target_model_id:
            body, _ = apply_target_model(body, target_model_id)
            route_model = target_model_id
        return ("ok", bound, body, route_model, decision.served_model)

    @staticmethod
    def _canonical_request_for_feature_gate(
        body: bytes, route_model: str,
    ) -> Any:
        """Build the adapter feature-gate input from the raw body.

        Mirrors ``request_requirements`` presence semantics (an empty
        declaration demands nothing) so the provider contract sees the
        same feature set the router evaluated.
        """
        from gateway.providers.types import CanonicalRequest

        try:
            payload_raw = json.loads(body.decode("utf-8")) if body else None
        except (ValueError, UnicodeDecodeError):
            payload_raw = None
        payload = payload_raw if isinstance(payload_raw, dict) else {}
        tools = payload.get("tools")
        tools_tuple = (
            tuple(tools) if isinstance(tools, list) and any(tools) else ())
        response_format = payload.get("response_format")
        if not isinstance(response_format, dict) or not response_format:
            response_format = None
        reasoning = payload.get("reasoning")
        if not isinstance(reasoning, dict) or not reasoning:
            reasoning = None
        return CanonicalRequest(
            endpoint="chat",
            model=route_model,
            stream=payload.get("stream") is True,
            tools=tools_tuple,
            response_format=response_format,
            reasoning=reasoning,
            payload=payload,
            client_headers={},
        )


    def acquire_admission(self, plan: RequestPlan, *, client: str,
                          priority: int, route_model: str,
                          timeout_s: float, log_entry: Any = None,
                          result_diagnostic: Any = None,
                          credential_identity: str = "",
                          cancel_check: Any = None) -> Any:
        """Admit the request through the generation's controller.

        Returns ``("admitted", event)`` on success, ``("disconnected",
        None)`` when the caller went away while queued, or
        ``("rejected", AdmissionRejection)`` carrying the exact legacy
        status/code/message mapping. The controller mechanics stay in
        the admission owner; only the call sequencing and the rejection
        contract move here. Admission happens AFTER routing/identity
        (a denied request must not consume a queue slot) and BEFORE
        credential acquisition (no lease is held while queued).
        """
        handler = self.handler
        if result_diagnostic is None:
            result_diagnostic = {}
        # One RPM unit per logical request: begin the request-owned
        # ticket here (after routing/identity, before any credential
        # is held) so the initial admission and every retry re-admit
        # share it. The shared decide skips RPM counting for ticketed
        # attempts; without a budget there is no RPM to count and the
        # legacy path is unchanged. A refused begin maps exactly like
        # the controller's own fail-fast RPM probe (same reason, same
        # retry hint keys), so callers cannot distinguish the two.
        logical = None
        controller_for_plan = getattr(
            self, "admission_controller_for_plan", None)
        if callable(controller_for_plan):
            controller = controller_for_plan(plan)
        else:
            # Lightweight direct fixtures mix in only this workflow owner.
            # The production RequestCoordinator always supplies the pinned
            # generation resolver above.
            try:
                controller = handler._ctl()
            except Exception:
                controller = None
        budget = getattr(controller, "shared_budget", None)
        target = getattr(plan, "target", None)
        target_provider = getattr(target, "provider", "") or None
        target_account = getattr(target, "account", "") or None
        if target is None and getattr(plan, "route", None) is not None:
            # Legacy routes bind credentials from the route environment. Use
            # the same canonical identity before admission, not after dispatch.
            from gateway.credentials.resolution import route_account_identity
            target_provider = getattr(plan, "route_provider", "") or None
            environment = getattr(plan.route, "environment", "") or ""
            target_account = route_account_identity(environment) or None
        target_model = (
            getattr(target, "model_id", "")
            or getattr(plan, "target_model", "")
            or route_model
        )
        if budget is not None:
            try:
                logical = budget.begin_logical_request(
                    client,
                    provider=(target_provider or getattr(
                        controller, "shared_provider_id",
                        getattr(controller, "_provider_id", ""))),
                    model=target_model,
                    account=(target_account or getattr(
                        controller, "account", "")),
                )
            except Exception:
                logical = None
            if logical is None:
                reason = getattr(
                    budget, "last_rejection_reason", "") or \
                    "client_rate_limit"
                try:
                    retry_after = float(
                        controller._capacity_retry_after_seconds())
                except Exception:
                    retry_after = 0.0
                result_diagnostic["rejection_reason"] = reason
                result_diagnostic["retry_admission_reason"] = reason
                result_diagnostic["retry_after_seconds"] = retry_after
                diagnostic = controller.admission_diagnostic(
                    client, priority, route_model)
                diagnostic.update(result_diagnostic)
                return ("rejected", map_admission_rejection(
                    diagnostic, controller.get_status()))
        target_endpoint = (
            getattr(target, "forwarded_path", "")
            or getattr(target, "endpoint", "")
            or None
        )
        target_env = (
            getattr(target, "environment", "")
            or getattr(getattr(plan, "route", None), "environment", "")
            or ""
        )
        target_k = None
        if target is not None or target_provider:
            from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key
            target_k = make_target_dispatch_key(
                target_provider or "",
                target_account or "",
                target_env,
                target_model,
                target_endpoint or "",
            )
        admission_kwargs = {
            "timeout": timeout_s,
            "result_diagnostic": result_diagnostic,
            "logical": logical,
            "provider": target_provider,
            "account": target_account,
        }
        if credential_identity:
            admission_kwargs["credential"] = credential_identity
        try:
            sig = inspect.signature(handler._admit_request)
            has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
            if has_varkw or "controller" in sig.parameters:
                admission_kwargs["controller"] = controller
            if (has_varkw or "target_key" in sig.parameters) and target_k:
                admission_kwargs["target_key"] = target_k
            if (has_varkw or "endpoint" in sig.parameters) and target_endpoint:
                admission_kwargs["endpoint"] = target_endpoint
        except Exception:
            pass
        # Go-mode initial acquisition is a separate policy owner. The caller
        # retains logical RPM accounting, target identity derivation, mode
        # selection, and the legacy Python fallback.
        logical_id = getattr(plan, "logical_request_id", "") or ""
        generation = getattr(plan, "generation", None)
        capacity_mode = str(getattr(generation, "capacity_mode", "") or "")
        if not capacity_mode:
            capacity_mode = configured_default_mode(
                getattr(generation, "config", None))
        selected_capacity_mode = resolve_capacity_mode(
            logical_id, default=capacity_mode)
        if selected_capacity_mode == "go":
            from gateway.runtime.coordinator_admission import (
                capacity_authority_for,
            )
            from gateway.runtime.coordinator_go_admission import (
                CoordinatorGoAdmission,
                GoInitialAdmissionContext,
            )
            idempotency_key = (
                getattr(plan, "idempotency_key", "")
                or getattr(getattr(plan, "route", None),
                           "idempotency_key", "")
                or ""
            )
            try:
                idempotency_key = str(idempotency_key)
            except Exception:
                idempotency_key = ""
            try:
                runtime_generation = int(
                    getattr(generation, "generation", 0) or 0)
            except (TypeError, ValueError):
                runtime_generation = 0
            context = GoInitialAdmissionContext(
                client=client,
                priority=priority,
                timeout_s=timeout_s,
                logical_request_id=logical_id,
                logical_ticket=logical,
                provider_id=target_provider or "",
                account_id=target_account or "",
                environment=target_env,
                model_id=target_model,
                target_id=target_k or "",
                endpoint=target_endpoint or "",
                credential_scope=credential_identity or "",
                runtime_generation=runtime_generation,
                idempotency_key=idempotency_key,
                log_entry=log_entry,
                diagnostics=result_diagnostic,
                cancel_check=cancel_check,
                controller=controller,
            )
            outcome = CoordinatorGoAdmission(
                handler, capacity_authority_for).admit(context)
            result_diagnostic.update(outcome.diagnostics)
            return outcome.as_legacy_tuple()
        shadow_request = None
        if selected_capacity_mode == "shadow":
            # Reuse the same immutable identity contract as the Go path.
            # The Python decision remains authoritative; this request is
            # only used to form a read-only PreviewAcquire observation.
            try:
                runtime_generation = int(
                    getattr(generation, "generation", 0) or 0)
            except (TypeError, ValueError):
                runtime_generation = 0
            idempotency_key = str(
                getattr(plan, "idempotency_key", "")
                or getattr(getattr(plan, "route", None),
                           "idempotency_key", "") or "")
            if not idempotency_key and logical_id:
                idempotency_key = "py-%s-a1" % logical_id
            deadline_unix_nano = 0
            try:
                effective_timeout = handler._effective_queue_wait_seconds(
                    timeout_s, controller=controller)
                effective_timeout = max(0.0, float(effective_timeout))
                admission_kwargs["timeout"] = effective_timeout
                if effective_timeout > 0:
                    deadline_unix_nano = (
                        time.time_ns()
                        + int(effective_timeout * 1_000_000_000))
            except (AttributeError, TypeError, ValueError):
                try:
                    effective_timeout = max(0.0, float(timeout_s or 0.0))
                except (TypeError, ValueError):
                    effective_timeout = 0.0
                if effective_timeout > 0:
                    deadline_unix_nano = (
                        time.time_ns()
                        + int(effective_timeout * 1_000_000_000))
            binding = CapacityBinding(
                provider_id=target_provider or "",
                account_id=target_account or "",
                environment=target_env,
                model_id=target_model,
                target_id=target_k or "",
                endpoint=target_endpoint or "",
                credential_scope=credential_identity or "",
                client_id=client,
                workload_class=("foreground" if priority <= 1
                                else "background"),
                runtime_generation=runtime_generation,
            )
            shadow_request = binding.initial_request(
                logical_request_id=str(logical_id or ""),
                worker_id=gateway_worker_id(), priority=int(priority or 0),
                deadline_unix_nano=deadline_unix_nano,
                idempotency_key=idempotency_key,
                logical_ticket=logical, log_entry=log_entry,
                result_diagnostic=result_diagnostic)
        if shadow_request is not None:
            def shadow_observer(receipt):
                note_python_decision(
                    get_mirror(), shadow_request.identity_fields(),
                    receipt.verdict, receipt.reason,
                    state_comparable=False,
                    decision_context={
                        "queued": receipt.queued,
                        "queue_entered_at_monotonic": (
                            receipt.queue_entered_at_monotonic),
                        "effective_deadline_monotonic_s": (
                            receipt.effective_deadline_monotonic_s),
                        "runtime_generation": receipt.runtime_generation,
                        "capacity_snapshot": dict(
                            receipt.capacity_snapshot),
                    })

            try:
                sig = inspect.signature(handler._admit_request)
                has_varkw = any(
                    p.kind == inspect.Parameter.VAR_KEYWORD
                    for p in sig.parameters.values())
                if has_varkw or "decision_observer" in sig.parameters:
                    admission_kwargs["decision_observer"] = shadow_observer
            except Exception:
                pass
        event = handler._admit_request(
            log_entry, client, priority, target_model, **admission_kwargs)
        if event is not None:
            try:
                event._logical_ticket = logical
            except Exception:
                pass
            if shadow_request is not None:
                try:
                    event._shadow_capacity_binding = CapacityBinding.from_request(
                        shadow_request)
                except Exception:
                    pass
        if event is not None:
            return ("admitted", event)
        reason = result_diagnostic.get("rejection_reason", "")
        if reason == "client_disconnected":
            return ("disconnected", None)
        diagnostic = controller.admission_diagnostic(
            client, priority, route_model)
        diagnostic.update(result_diagnostic)
        return ("rejected", map_admission_rejection(
            diagnostic, controller.get_status()))


    def _reenter_for_retry(self, **kwargs: Any) -> Any:
        """Compatibility callback to the retry-admission owner."""
        return reenter_for_retry(**kwargs)


    def decide_after_failure(self, logical: Any, attempt: Any, *,
                             idempotent: bool = False,
                             provider_supports_retry: bool = False,
                             policy: str = "default",
                             max_attempts: int = 3,
                             lifecycle_v2: bool = True) -> Any:
        """Lifecycle-authorized verdict for one failed physical attempt.

        The coordinator executes only attempts the ``LogicalRequest``
        authorizes. C2-01: non-replay of uncertain execution is the
        DEFAULT -- an UNKNOWN outcome terminates the logical request
        as UNCERTAIN (exactly once, via the lifecycle) instead of
        replaying. Pass ``lifecycle_v2=False`` only behind the explicit
        legacy compatibility policy (``FI_GW_LEGACY_UNKNOWN_RETRY``):
        UNKNOWN then retries per the legacy transient contract, with
        the documented double-execution risk. A refused decision or an
        exhausted budget refuses the retry. Returns ``("retry",
        decision)``, ``("uncertain", decision)`` or ``("refuse",
        decision)`` -- never a bare bool.
        """
        from gateway.lifecycle import RetryDecision

        decision = logical.evaluate_retry(
            attempt,
            idempotent=idempotent,
            provider_supports_retry=provider_supports_retry,
            policy=policy,
            max_attempts=max_attempts,
            # v2 ON (uncertain, never replay unobserved dispatches) is the
            # default; v2 OFF is the explicit legacy replay contract.
            retry_unknown=not lifecycle_v2,
        )
        if decision.action == RetryDecision.UNCERTAIN_OUTCOME:
            if logical.terminal_recorded:
                # The terminal outcome was already recorded exactly once;
                # a second terminal transition would raise, so refuse.
                return ("refuse", decision)
            logical.mark_transport_unknown(attempt, decision.reason)
            return ("uncertain", decision)
        if not decision.allowed:
            return ("refuse", decision)
        return ("retry", decision)
