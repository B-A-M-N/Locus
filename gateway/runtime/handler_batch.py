"""Batch inference HTTP surface: client-facing endpoints and operator controls.

Two distinct, deliberately separate faces, both reusing existing Locus
infrastructure rather than inventing a second server, router, or auth path:

1. **Client-facing** (`/v1/batches`, `/v1/batches/{id}`,
   ``/v1/batches/{id}/cancel``) resolve the caller through the EXISTING
   identity layer (``RequestCoordinator.prepare_request`` /
   ``resolve_plan``), so a submission is rejected the same way an ordinary
   request would be when there is no authorized client identity, and a job
   may only be read/cancelled by its owning client (another client's job is
   answered 404 -- never confirmed to exist).

2. **Operator control** (`/__locus_gateway_batches*`) requires the same
   status credential as every other control endpoint and lets the dashboard
   list, inspect, and cancel jobs without impersonating a client. The
   dashboard reads are observational; cancellation is a split-mutation that
   still flows through this single owner.

Batch policy (enablement, execution mode, job/active caps, scheduling
priority, budget, retention, client/provider permissions) is read from the
ACTIVE generation's ``GatewayConfig`` so it is generation-checked like every
other reloadable policy. Native batch delegation is capability-gated and
never silently weakened: an explicit ``native`` request against a provider
that does not declare native batch fails closed.

No prompt or response content is ever accepted or stored here: each submitted
request is reduced to a bounded descriptor + fingerprint by the service
before it reaches the durable store.
"""
from __future__ import annotations

import json
import time
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, urlsplit

from gateway.batch.job import BatchExecutionMode, BatchJobState, UsageProvenance
from gateway.batch.job_projection import job_detail, job_summary
from gateway.batch.runtime_policy import batch_runtime_policy
from gateway.batch.native_executor_factory import (
    build_native_executor,
    serving_capacity_mode,
)
from gateway.batch.cancellation_dispatch import dispatch_native_provider_cancel
from gateway.batch.submission_flow import submit_validated_batch
from gateway.batch.submission_envelope import (
    BatchSubmissionEnvelopeError,
    decode_batch_submission_body,
)
from gateway.batch.service import (
    BatchNotNativeCapable, BatchSubmissionService, RetentionResult,
)
from gateway.batch.submission import validate_batch_submission
from gateway.batch.dispatch import (
    dispatch_gateway_managed_job, dispatch_native_job,
)
from gateway.batch.gateway_dispatch import dispatch_generation_bound_job
from gateway.security.auth import AuthenticationFailed, AuthorizationDenied


#: Ceiling on one batch-submission body. A job may legitimately carry many
#: requests, but a single HTTP body must stay bounded; per-request content is
#: reduced to fingerprints before any durable write, so the body is transient.
_BATCH_SUBMIT_BODY_MAX = 16 * 1024 * 1024
#: Maximum jobs returned by one list page (backstop under the dashboard's
#: gateway-body cap). Cursor pagination pages beyond this.
_BATCH_LIST_LIMIT = 100
_BATCH_ENFORCEMENT = {
    "batch_enabled": "local",
    "batch_execution_mode": "local",
    "batch_max_job_size": "local",
    "batch_max_active_jobs": "local",
    "batch_scheduling_priority": "local",
    "batch_budget_usd": "local",
    "batch_retention_seconds": "local",
    "batch_client_permissions": "local",
    "batch_provider_permissions": "local",
    "batch_native_providers": "local",
    "batch_max_total_payload_bytes": "local",
    "batch_staging_retention_seconds": "local",
}

_NOT_FOUND_CODE = "batch_job_not_found"


class GatewayBatchMixin:
    """Batch endpoints. Mixed into ``GatewayHandler`` after the control mixin."""

    # Directly constructed legacy fixtures have no Runtime to own lifecycle.
    # Production stores the owner on Runtime.batch_runtime_owner.
    _legacy_batch_runtime_owner: Any = None

    # -- service construction ----------------------------------------------

    def _batch_runtime(self) -> Any:
        """Resolve process lifecycle from the serving application first."""
        target_cls = self if isinstance(self, type) else type(self)
        application = getattr(getattr(self, "server", None),
                              "application", None)
        if application is not None:
            runtime = getattr(application, "runtime", None)
            if runtime is None:
                raise RuntimeError(
                    "serving application has no initialized runtime")
            return runtime
        return (getattr(self, "runtime", None)
                or getattr(target_cls, "runtime", None))

    def _get_batch_service(self) -> Any:
        """Get the runtime-owned batch service, with fixture compatibility."""
        from gateway.batch.store import default_job_store_path
        target_cls = self if isinstance(self, type) else type(self)
        runtime = GatewayBatchMixin._batch_runtime(self)
        application = getattr(getattr(self, "server", None),
                              "application", None)
        if application is not None:
            generation = getattr(self, "_request_generation", None)
            if generation is None:
                generation = getattr(runtime, "generation", None)
        else:
            generation = getattr(self, "generation", None)
            if generation is None and runtime is not None:
                generation = getattr(runtime, "generation", None)
            if generation is None:
                generation = getattr(target_cls, "generation", None)
        config = (getattr(generation, "config", None) if generation is not None
                  else getattr(self, "config", None)
                  or getattr(target_cls, "config", None))
        policy = batch_runtime_policy(config)
        executor_factory = (getattr(self, "_native_executor_for", None)
                            or getattr(target_cls, "_native_executor_for", None))
        from gateway.runtime.batch_runtime_owner import runtime_owner
        owner = runtime_owner(runtime, target_cls)
        return owner.get_service(
            store_path=default_job_store_path(), generation=generation,
            policy=policy, executor_factory=executor_factory)

    def _batch_policy(self, config: Any = None) -> Dict[str, Any]:
        """Project the batch-relevant settings from the active generation."""
        target_cls = self if isinstance(self, type) else type(self)
        cfg = config if config is not None else (getattr(self, "config", None) or getattr(target_cls, "config", None))
        return batch_runtime_policy(cfg)

    # -- response helpers ---------------------------------------------------

    def _send_batch_json(self, status: int, payload: Any) -> None:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except (OSError, TimeoutError):
            # Client already went away; nothing further to report.
            pass
        self.close_connection = True

    def _send_batch_error(self, status: int, code: str, message: str) -> None:
        self._send_batch_json(status, {
            "error": {"code": code, "message": message, "status": status}})

    # -- identity -----------------------------------------------------------

    def _assert_upstream_dispatch_ready(self) -> None:
        """Fail closed before initiating upstream work if runtime publication failed."""
        rt = GatewayBatchMixin._batch_runtime(self)
        if rt is not None and getattr(rt, "publication_failure", ()):
            from gateway.runtime.composition import RuntimePublicationError
            gen_num = getattr(getattr(rt, "generation", None), "generation", 0)
            raise RuntimePublicationError(gen_num, tuple(rt.publication_failure))

    def _resolve_batch_principal(self, *, method: str = "POST", nondisclose_404: bool = False,
                                 allow_degraded: bool = False) -> Any:
        """Resolve the caller through the EXISTING identity/auth path.

        Reuses ``RequestCoordinator`` so a batch submission/read is
        authenticated and authorized exactly like an ordinary request:
        missing or invalid identity fails closed, and the plan carries the
        already-authorized principal and resolved environment.
        """
        coordinator = self._new_request_coordinator()
        generation = coordinator.prepare_request()
        resolved = coordinator.resolve_plan(generation, method=method, allow_degraded=allow_degraded)
        if isinstance(resolved, tuple):
            if resolved and resolved[0] == "route_error":
                if nondisclose_404:
                    self._send_batch_error(404, _NOT_FOUND_CODE, "No such batch job.")
                else:
                    self._send_route_error()
                return None
            _, status, code, message = resolved
            if nondisclose_404 and status == 403:
                self._send_batch_error(404, _NOT_FOUND_CODE, "No such batch job.")
                return None
            self._send_client_error(status, code, message)
            return None
        return resolved

    # -- control endpoints (status credential) ------------------------------

    def _prune_batch_terminal(
        self, service: Any, policy: Dict[str, Any],
    ) -> RetentionResult:
        # The SERVICE owns the retention rule; the HTTP layer only says
        # how long the deployment keeps terminal jobs.
        retention = policy.get("retention_seconds", 0.0)
        try:
            result = service.prune_expired(retention)
        except Exception:
            return RetentionResult.failed("retention_sweep_failed")
        return (result if isinstance(result, RetentionResult)
                else RetentionResult.failed("retention_result_unavailable"))

    @staticmethod
    def _retention_status_field(result: RetentionResult) -> Dict[str, Any]:
        """Expose only content-free failure evidence on operator reads."""
        if result.completed:
            return {}
        return {"retention_cleanup": result.status_projection()}

    def _handle_batch_control_list(self) -> None:
        if not self._authorize_control_endpoint():
            self._send_batch_error(
                401, "gateway_authentication_required",
                "A valid status credential is required.")
            return
        service = self._get_batch_service()
        config = self._active_config()
        policy = self._batch_policy(config)
        retention_result = self._prune_batch_terminal(service, policy)
        try:
            limit, before = self._batch_list_params()
        except ValueError as exc:
            self._send_batch_error(400, "invalid_batch_query", str(exc))
            return
        records = service.store.list_jobs(
            limit=limit + 1, before=before)
        has_more = len(records) > limit
        page = records[:limit]
        payload = {
            "schema_version": 1,
            "enabled": policy["enabled"],
            "mode": policy["mode"],
            "native_providers": list(policy.get("native_providers", ())),
            "foreground_headroom_enabled": bool(
                policy.get("foreground_headroom_enabled", False)),
            "jobs": [job_summary(r) for r in page],
            "count": len(page),
            "limit": limit,
            "has_more": has_more,
            "next_cursor": str(page[-1].created_at) if (has_more and page) else None,
        }
        payload.update(self._retention_status_field(retention_result))
        self._send_batch_json(200, payload)

    def _handle_batch_control_detail(self, job_id: str) -> None:
        if not self._authorize_control_endpoint():
            self._send_batch_error(
                401, "gateway_authentication_required",
                "A valid status credential is required.")
            return
        service = self._get_batch_service()
        retention_result = self._prune_batch_terminal(
            service, self._batch_policy(self._active_config()))
        record = service.store.get_job(job_id)
        if record is None:
            self._send_batch_error(404, _NOT_FOUND_CODE,
                                   "No such batch job.")
            return
        payload = {"schema_version": 1, "job": job_detail(record)}
        payload.update(self._retention_status_field(retention_result))
        self._send_batch_json(200, payload)

    def _handle_batch_control_cancel(self, job_id: str) -> None:
        if not self._authorize_control_endpoint():
            self._send_batch_error(
                401, "gateway_authentication_required",
                "A valid status credential is required.")
            return
        service = self._get_batch_service()
        record, action = service.cancel_job(job_id)
        if record is None:
            self._send_batch_error(404, _NOT_FOUND_CODE,
                                   "No such batch job.")
            return
        if (action == "cancellation_requested"
                and record.mode == BatchExecutionMode.NATIVE
                and str(record.provider).lower() in ("anthropic", "openai")):
            generation = None
            principal = None
            try:
                generation = self._new_request_coordinator().prepare_request()
                resolver = getattr(generation, "principal_resolver", None)
                if resolver is not None:
                    principal = resolver.resolve_cooperative("dashboard-operator")
            except Exception:
                pass
            outcome = dispatch_native_provider_cancel(
                record, principal=principal, generation=generation,
                policy=self._batch_policy(
                    getattr(generation, "config", None)),
                executor_factory=self._native_executor_for,
                get_job=service.store.get_job)
            if outcome.error is not None:
                self._send_batch_error(
                    outcome.error.status, outcome.error.code,
                    outcome.error.message)
                return
            record, action = outcome.record or record, outcome.action
        status = 200
        if action == "terminal":
            status = 409
        self._send_batch_json(status, {
            "schema_version": 1,
            "cancel_requested": record.cancel_requested,
            "state": record.state.value,
            "action": action,
        })

    def _handle_batch_control_submit(self) -> None:
        """Operator batch submission (status credential).

        The dashboard composer posts here under the status credential after
        the operator session check. The job is owned by the
        ``dashboard-operator`` cooperative identity and is authorized with
        the same provider/account scope policy as client submissions;
        execution dispatches through the same admission-controlled
        executor. Payloads are transient and fingerprinted, never stored.
        """
        if not self._authorize_control_endpoint():
            self._send_batch_error(
                401, "gateway_authentication_required",
                "A valid status credential is required.")
            return
        try:
            self._assert_upstream_dispatch_ready()
        except Exception as exc:
            self._send_batch_error(
                503, "runtime_publication_incomplete",
                f"gateway runtime publication is incomplete; dispatch is temporarily unavailable ({exc})")
            return
        application = getattr(getattr(self, "server", None),
                              "application", None)
        try:
            generation = self._new_request_coordinator().prepare_request()
        except Exception as exc:
            if application is not None:
                self._send_batch_error(
                    503, "runtime_generation_unavailable",
                    f"serving runtime generation is unavailable ({exc})")
                return
            generation = None
        config = (getattr(generation, "config", None)
                  if generation is not None else None)
        config = config or self._active_config()
        policy = self._batch_policy(config)
        if not policy["enabled"]:
            self._send_batch_error(
                403, "batch_disabled",
                "Batch inference is disabled on this gateway. An operator "
                "must set LOCUS_BATCH_ENABLED=1 to enable it.")
            return
        try:
            body = self._read_batch_body(required=True)
        except _BatchBodyError as exc:
            self._send_batch_error(exc.status, exc.code, str(exc))
            return
        try:
            data = decode_batch_submission_body(body)
        except BatchSubmissionEnvelopeError as exc:
            self._send_batch_error(
                400, "invalid_batch_submission", str(exc))
            return
        environment = data.get("environment")
        if application is not None:
            configured = set(getattr(generation, "environments", {}) or {})
        else:
            configured = set(getattr(self, "environments", {}) or {})
        configured.add(getattr(config, "provider_id", "") or "")
        if not isinstance(environment, str) or environment not in configured:
            self._send_batch_error(
                400, "invalid_batch_submission",
                "'environment' must name a configured route.")
            return
        provider = data.get("provider")
        if not isinstance(provider, str) or not provider or len(provider) > 96:
            self._send_batch_error(
                400, "invalid_batch_submission",
                "'provider' must be a non-empty string.")
            return
        if policy["provider_permissions"].get(provider) == "deny":
            self._send_batch_error(
                403, "batch_provider_denied",
                f"Batch inference is denied for provider {provider!r}.")
            return
        requested_mode = data.get("mode") or policy["mode"]
        try:
            mode = self._resolve_submission_mode(
                requested_mode, provider, generation=generation,
                policy=policy, environment=environment)
        except ValueError as exc:
            self._send_batch_error(
                400, "batch_submission_mode_rejected", str(exc))
            return
        client_key = getattr(self, "_resolved_client_key", None)
        if client_key is not None:
            if client_key.providers and provider not in client_key.providers:
                self._send_batch_error(
                    403, "batch_authorization_denied",
                    f"provider '{provider}' is not permitted for this client key")
                return
            account = data.get("account")
            if client_key.accounts and account not in client_key.accounts:
                self._send_batch_error(
                    403, "batch_authorization_denied",
                    f"account '{account}' is not permitted for this client key")
                return
        _native_executor = None
        if mode == BatchExecutionMode.NATIVE:
            _native_executor = self._native_executor_for(
                provider=provider,
                principal=None,  # resolved below for control submit
                environment=environment, generation=generation, policy=policy)
            if _native_executor is None:
                self._send_batch_error(
                    501, "batch_native_unsupported",
                    "Native batch delegation is not available for this provider. "
                    "Submit with mode 'gateway_managed' instead.")
                return
        resolver = getattr(generation, "principal_resolver", None)
        if resolver is None and application is None:
            resolver = getattr(self, "principal_resolver", None)
        if resolver is None or not hasattr(resolver, "resolve_cooperative"):
            self._send_batch_error(
                503, "batch_principal_unavailable",
                "Batch submission requires a principal resolver.")
            return
        principal = resolver.resolve_cooperative("dashboard-operator")
        try:
            submission = validate_batch_submission(
                data, principal=principal.name, environment=environment,
                mode=mode, generation=generation)
        except ValueError as exc:
            self._send_batch_error(400, "invalid_batch_submission", str(exc))
            return
        result = submit_validated_batch(
            service=self._get_batch_service(), submission=submission,
            principal=principal, client_key=client_key, policy=policy)
        if not result.accepted:
            self._send_batch_error(result.status, result.code, result.message)
            return
        record, created = result.record, result.created
        self._send_batch_json(
            201 if created else 200,
            {
                "schema_version": 1,
                "job_id": record.job_id,
                "status": record.state.value,
                "mode": record.mode.value,
                "request_count": record.request_count,
                "idempotency_key": record.idempotency_key,
                "created": created,
            })
        self._dispatch_created_batch_job(
            record=record, submission=submission, principal=principal,
            environment=environment, native_executor=_native_executor,
            generation=generation, created=created)

    def _dispatch_created_batch_job(
        self,
        *,
        record: Any,
        submission: Any,
        principal: Any,
        environment: str,
        generation: Any,
        native_executor: Any = None,
        created: bool = True,
    ) -> None:
        """Dispatch a newly created batch job (idempotent; no-op on replays)."""
        if not created:
            return
        if record.mode == BatchExecutionMode.GATEWAY_MANAGED:
            self._dispatch_batch_job(
                record.job_id, list(submission.requests),
                principal=principal, environment=environment,
                selected_provider=submission.provider,
                selected_account=submission.account,
                generation=generation)
        elif record.mode == BatchExecutionMode.NATIVE and native_executor is not None:
            native_executor.principal = principal
            _model = str(submission.requests[0].get("model") or "") \
                if submission.requests else ""
            self._dispatch_native_batch_job(
                record.job_id, native_executor, model=_model)

    # -- client-facing endpoints (client identity) --------------------------

    def _handle_batch_submit(self) -> None:
        try:
            self._assert_upstream_dispatch_ready()
        except Exception as exc:
            self._send_batch_error(
                503, "runtime_publication_incomplete",
                f"gateway runtime publication is incomplete; dispatch is temporarily unavailable ({exc})")
            return
        plan = self._resolve_batch_principal(method="POST", allow_degraded=False)
        if plan is None:
            return
        principal = plan.principal
        environment = plan.route.environment
        application = getattr(getattr(self, "server", None),
                              "application", None)
        config = getattr(plan.generation, "config", None)
        if config is None and application is not None:
            self._send_batch_error(
                503, "runtime_generation_unavailable",
                "serving runtime generation is unavailable")
            return
        if config is None:
            # Direct legacy fixtures have no attached serving application.
            config = getattr(self, "config", None)
        policy = self._batch_policy(config)
        if not policy["enabled"]:
            self._send_batch_error(
                403, "batch_disabled",
                "Batch inference is disabled on this gateway. An operator "
                "must set LOCUS_BATCH_ENABLED=1 to enable it.")
            return
        if policy["client_permissions"].get(principal.name) == "deny":
            self._send_batch_error(
                403, "batch_client_denied",
                f"Batch inference is denied for client {principal.name}.")
            return
        try:
            body = self._read_batch_body(required=True)
        except _BatchBodyError as exc:
            self._send_batch_error(exc.status, exc.code, str(exc))
            return
        try:
            data = decode_batch_submission_body(body)
        except BatchSubmissionEnvelopeError as exc:
            self._send_batch_error(
                400, "invalid_batch_submission", str(exc))
            return
        requested_mode = data.get("mode")
        if requested_mode is not None and (
                not isinstance(requested_mode, str)
                or requested_mode.strip().lower() not in {
                    "provider_default", "native", "gateway_managed"}):
            self._send_batch_error(
                400, "invalid_batch_submission",
                "'mode' must be 'provider_default', 'native', or "
                "'gateway_managed'.")
            return
        provider = data.get("provider")
        if not isinstance(provider, str) or not provider or len(provider) > 96:
            self._send_batch_error(
                400, "invalid_batch_submission",
                "'provider' must be a non-empty string.")
            return
        # Per-provider permission gate (after the body names a provider).
        if policy["provider_permissions"].get(provider) == "deny":
            self._send_batch_error(
                403, "batch_provider_denied",
                f"Batch inference is denied for provider {provider!r}.")
            return
        # Resolve the effective execution mode against provider capabilities
        # BEFORE building the submission; native requests never silently
        # weaken to gateway-managed.
        if requested_mode is None:
            requested_mode = policy["mode"]
        try:
            mode = self._resolve_submission_mode(
                requested_mode, provider, generation=plan.generation,
                policy=policy, environment=environment)
        except ValueError as exc:
            self._send_batch_error(
                400, "batch_submission_mode_rejected", str(exc))
            return
        client_key = getattr(self, "_resolved_client_key", None)
        if client_key is not None:
            if client_key.providers and provider not in client_key.providers:
                self._send_batch_error(
                    403, "batch_authorization_denied",
                    f"provider '{provider}' is not permitted for this client key")
                return
            account = data.get("account")
            if client_key.accounts and account not in client_key.accounts:
                self._send_batch_error(
                    403, "batch_authorization_denied",
                    f"account '{account}' is not permitted for this client key")
                return
        _native_executor = None
        if mode == BatchExecutionMode.NATIVE:
            _native_executor = self._native_executor_for(
                provider=provider, principal=principal,
                environment=environment, generation=plan.generation,
                policy=policy)
            if _native_executor is None:
                # Default-off: no capability/allowlist/authority -> fail
                # closed instead of accepting a job that would never run.
                self._send_batch_error(
                    501, "batch_native_unsupported",
                    "Native batch delegation is not available for this provider. "
                    "Submit with mode 'gateway_managed' instead.")
                return
        try:
            submission = validate_batch_submission(
                data, principal=principal.name, environment=environment,
                mode=mode, generation=plan.generation)
        except ValueError as exc:
            self._send_batch_error(400, "invalid_batch_submission", str(exc))
            return
        result = submit_validated_batch(
            service=self._get_batch_service(), submission=submission,
            principal=principal, client_key=client_key, policy=policy)
        if not result.accepted:
            self._send_batch_error(result.status, result.code, result.message)
            return
        record, created = result.record, result.created
        self._send_batch_json(
            201 if created else 200,
            {
                "schema_version": 1,
                "job_id": record.job_id,
                "status": record.state.value,
                "mode": record.mode.value,
                "request_count": record.request_count,
                "idempotency_key": record.idempotency_key,
                "created": created,
            })
        self._dispatch_created_batch_job(
            record=record, submission=submission, principal=principal,
            environment=environment, native_executor=_native_executor,
            generation=plan.generation, created=created)


    # -- native dispatch (default-off) ---------------------------------------

    def _native_executor_for(self, *, provider: str, principal: Any,
                             environment: str, generation: Any,
                             policy: Dict[str, Any],
                             batch_service: Any = None) -> Any:
        """Compatibility adapter to the stateless native executor factory."""
        return build_native_executor(
            provider=provider,
            principal=principal,
            environment=environment,
            generation=generation,
            policy=policy,
            get_service=self._get_batch_service,
            batch_service=batch_service,
            capacity_mode_resolver=serving_capacity_mode,
            factory_override=getattr(
                type(self), "_batch_native_executor_factory", None),
        )

    def _dispatch_native_batch_job(self, job_id: str, executor: Any, *,
                                   model: str, endpoint: str = "chat") -> None:
        """Delegate native background execution to the batch dispatcher."""
        target_cls = self if isinstance(self, type) else type(self)
        runtime = GatewayBatchMixin._batch_runtime(self)
        from gateway.runtime.batch_runtime_owner import runtime_owner
        owner = runtime_owner(runtime, target_cls)
        dispatch_native_job(
            job_id, executor, model=model, endpoint=endpoint,
            supervisor=owner.supervisor)

    # -- execution dispatch -------------------------------------------------

    #: Test seam: when set on the handler class, dispatch uses this resolver
    #: (index, item) -> (adapter, target, credential) instead of resolving
    #: from the active generation. Production never sets it.
    _batch_execution_resolver: Any = None

    def _dispatch_batch_job(self, job_id: str, requests: Any,
                            *, principal: Any, environment: str,
                            generation: Any,
                            selected_provider: str = "",
                            selected_account: str = "") -> None:
        """Adapt the HTTP handler context for the batch launch coordinator."""
        service = self._get_batch_service()
        config = (getattr(generation, "config", None) if generation
                  else getattr(self, "config", None))
        policy = self._batch_policy(config)
        dispatch_generation_bound_job(
            job_id, requests, service=service, principal=principal,
            environment=environment, generation=generation,
            runtime=GatewayBatchMixin._batch_runtime(self), policy=policy,
            selected_provider=selected_provider,
            selected_account=selected_account,
            legacy_admission_controller=getattr(
                self, "admission_controller", None),
            fallback_config=config,
            fallback_environments=getattr(self, "environments", {}),
            fallback_provider_id=getattr(self, "provider_id", ""),
            execution_resolver_override=getattr(
                self, "_batch_execution_resolver", None),
            dispatch=dispatch_gateway_managed_job)

    def _handle_batch_get(self, job_id: str) -> None:
        plan = self._resolve_batch_principal(method="GET", nondisclose_404=True, allow_degraded=True)
        if plan is None:
            return
        service = self._get_batch_service()
        retention_result = self._prune_batch_terminal(
            service, self._batch_policy())
        # Fail closed: another client's job or an unauthorized job is
        # indistinguishable from a missing job -- never confirm existence.
        client_key = getattr(self, "_resolved_client_key", None)
        try:
            record = service.get_authorized_job(
                job_id, plan.principal, client_key=client_key)
        except (AuthenticationFailed, AuthorizationDenied):
            self._send_batch_error(404, _NOT_FOUND_CODE,
                                   "No such batch job.")
            return
        if record is None:
            self._send_batch_error(404, _NOT_FOUND_CODE,
                                   "No such batch job.")
            return
        payload = {"schema_version": 1, "job": job_detail(record)}
        payload.update(self._retention_status_field(retention_result))
        self._send_batch_json(200, payload)

    def _handle_batch_cancel(self, job_id: str) -> None:
        plan = self._resolve_batch_principal(method="POST", nondisclose_404=True, allow_degraded=True)
        if plan is None:
            return
        service = self._get_batch_service()
        client_key = getattr(self, "_resolved_client_key", None)
        try:
            record = service.get_authorized_job(
                job_id, plan.principal, client_key=client_key)
        except (AuthenticationFailed, AuthorizationDenied):
            self._send_batch_error(404, _NOT_FOUND_CODE,
                                   "No such batch job.")
            return
        if record is None:
            self._send_batch_error(404, _NOT_FOUND_CODE,
                                   "No such batch job.")
            return
        record, action = service.cancel_job(job_id)
        if (action == "cancellation_requested"
                and record is not None
                and record.mode == BatchExecutionMode.NATIVE
                and str(record.provider).lower() in ("anthropic", "openai")):
            outcome = dispatch_native_provider_cancel(
                record, principal=plan.principal, generation=plan.generation,
                policy=self._batch_policy(
                    getattr(plan.generation, "config", None)),
                executor_factory=self._native_executor_for,
                get_job=service.store.get_job)
            if outcome.error is not None:
                self._send_batch_error(
                    outcome.error.status, outcome.error.code,
                    outcome.error.message)
                return
            record, action = outcome.record or record, outcome.action
        status = 200
        if action == "terminal":
            status = 409
        self._send_batch_json(status, {
            "schema_version": 1,
            "cancel_requested": record.cancel_requested,
            "state": record.state.value,
            "action": action,
        })

    # -- body / validation helpers ------------------------------------------

    def _read_batch_body(self, *, required: bool) -> bytes:
        from gateway.runtime.http_control import (
            ControlBodyError, read_control_body,
        )
        try:
            body = read_control_body(
                self, max_bytes=_BATCH_SUBMIT_BODY_MAX, timeout=20.0)
        except ControlBodyError as exc:
            raise _BatchBodyError(exc.status, exc.code, str(exc)) from None
        if required and not body.strip():
            raise _BatchBodyError(
                400, "invalid_batch_submission",
                "A batch submission requires a non-empty JSON body.")
        return body

    def _batch_list_params(self) -> "tuple[int, Optional[float]]":
        """Parse ``?limit=&cursor=`` for a paginated batch list.

        ``limit`` is the maximum page size (clamped to ``_BATCH_LIST_LIMIT``);
        ``cursor`` is the ``created_at`` of the last item on the previous
        page, used as ``before`` so pages do not overlap. Returns
        ``(limit, before)``; raises ValueError on a malformed cursor so the
        caller can answer 400.
        """
        query = urlsplit(self.path).query
        values: Dict[str, str] = {}
        if query:
            parsed = parse_qs(query, keep_blank_values=False, max_num_fields=8)
            if any(len(item) != 1 for item in parsed.values()):
                raise ValueError("batch list query parameters must not repeat")
            values = {key: item[0] for key, item in parsed.items()}
        if set(values) - {"limit", "cursor"}:
            raise ValueError("unsupported batch list query parameter")
        limit = _BATCH_LIST_LIMIT
        before: Optional[float] = None
        if "limit" in values:
            raw = values["limit"]
            if not raw.isdigit() or int(raw) < 1:
                raise ValueError("'limit' must be a positive integer")
            limit = min(int(raw), _BATCH_LIST_LIMIT)
        if "cursor" in values:
            try:
                before = float(values["cursor"])
            except ValueError:
                raise ValueError("'cursor' must be a number") from None
        return limit, before

    def _resolve_submission_mode(
            self, requested: Any, provider: str, *, generation: Any = None,
            policy: Optional[Dict[str, Any]] = None,
            environment: str = "") -> BatchExecutionMode:
        """Resolve the effective execution mode against provider capabilities.

        The submission's ``mode`` (or the operator default) is resolved by the
        service against the provider's declared capabilities; an explicit
        ``native`` request for a provider without native batch support fails
        closed with :class:`BatchNotNativeCapable`.

        The capabilities are read from the adapter the SHARED SELECTOR binds
        for the serving generation -- the adapter that would execute the
        job -- so the resolved mode can never disagree with the executor.
        """
        from gateway.router.adapter_selection import select_adapter_for_target
        provider = str(provider or "")
        provider_binding = provider.strip().lower()
        # Production callers pass the generation they already pinned for
        # this request. Keep the mirror lookup only for direct legacy fixtures.
        selected_generation = (generation if generation is not None else
                               getattr(self, "generation", None))
        caps = None
        try:
            adapter = select_adapter_for_target(
                selected_generation, provider_binding, environment)
            caps = adapter.capabilities() if adapter is not None else None
        except Exception:
            # Unbound/unknown provider: never claim a capability we
            # cannot verify. Mode resolution falls back to gateway-managed
            # unless an explicit native request is refused below.
            caps = None
        try:
            if policy is None:
                policy = self._batch_policy(getattr(self, "config", None))
            return BatchSubmissionService.resolve_execution_mode(
                requested or "", caps, provider=provider,
                native_providers=policy.get("native_providers", ()))
        except BatchNotNativeCapable as exc:
            raise ValueError(f"native batch is not supported for {provider!r}: "
                             f"{exc}") from None


class _BatchBodyError(Exception):
    """Typed body/validation failure with an HTTP status and code."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


from gateway.runtime.batch_lifecycle import (
    initialize_batch_runtime,
    refresh_batch_supervisor,
)


__all__ = ["GatewayBatchMixin", "_BatchBodyError", "initialize_batch_runtime", "refresh_batch_supervisor"]
