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
import threading
import time
from collections import Counter
from collections.abc import Mapping
from typing import Any, Dict, List, Optional, Sequence
from urllib.parse import parse_qs, urlsplit

from gateway.batch.job import (
    BatchExecutionMode, BatchJobState, BatchRequestResult, RequestOutcome,
    UsageProvenance,
)
from gateway.batch.service import BatchNotNativeCapable, BatchSubmission


#: Ceiling on one batch-submission body. A job may legitimately carry many
#: requests, but a single HTTP body must stay bounded; per-request content is
#: reduced to fingerprints before any durable write, so the body is transient.
_BATCH_SUBMIT_BODY_MAX = 16 * 1024 * 1024
#: Maximum jobs returned by one list page (backstop under the dashboard's
#: gateway-body cap). Cursor pagination pages beyond this.
_BATCH_LIST_LIMIT = 100
#: Terminal outcomes reported in a per-request results window.
_DETAIL_RESULTS_CAP = 400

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
}

_NOT_FOUND_CODE = "batch_job_not_found"


class GatewayBatchMixin:
    """Batch endpoints. Mixed into ``GatewayHandler`` after the control mixin."""

    #: Guards lazy construction of the shared job service. The service (and
    #: its store) is created once per process/reload so concurrent submissions
    #: share the store's write serialization; the instance attribute shadows
    #: the class-level one below after first use.
    _batch_service: Any = None
    _batch_service_lock = threading.Lock()

    # -- service construction ----------------------------------------------

    def _get_batch_service(self) -> Any:
        """Return the process-wide batch service, building it once lazily.

        The store path is resolved from ``LOCUS_BATCH_JOB_STORE_PATH`` at
        first use so tests can point it at a temp database. Construction is
        guarded so concurrent requests do not create competing stores over
        the same file (separate connections already serialize via WAL, but a
        single service keeps the write serialization explicit).
        """
        service = getattr(self, "_batch_service", None)
        from gateway.batch.store import default_job_store_path
        store_path = default_job_store_path()
        if service is not None and getattr(
                getattr(service, "store", None), "database_path", None) == store_path:
            return service
        with self._batch_service_lock:
            service = getattr(self, "_batch_service", None)
            if service is not None and getattr(
                    getattr(service, "store", None), "database_path", None) == store_path:
                return service
            from gateway.batch.service import BatchSubmissionService
            from gateway.batch.store import BatchJobStore
            store = BatchJobStore(database_path=store_path)
            service = BatchSubmissionService(store)
            # Restart reconciliation: request payloads are transient (never
            # persisted), so a PENDING/RUNNING job found at construction
            # belongs to a previous process whose executor is gone. It can
            # never be resumed safely -- mark it UNCERTAIN so it is never
            # reported as executing and never replayed blindly.
            try:
                for stale in store.list_jobs(limit=1000):
                    if stale.state in (BatchJobState.PENDING, BatchJobState.RUNNING):
                        store.update_state(stale.job_id, BatchJobState.UNCERTAIN)
            except Exception:
                pass
            self._batch_service = service
            # NOTE: the assignment above creates an instance attribute on
            # this one handler instance (BaseHTTPRequestHandler instances
            # are per-request), so also pin it on the class: otherwise every
            # request would reconstruct the service and its restart
            # reconciliation would mark the previous request's PENDING job
            # UNCERTAIN. Class-level pinning makes construction once per
            # process, which is what the reconciliation assumes.
            type(self)._batch_service = service
            return service

    def _batch_policy(self, config: Any = None) -> Dict[str, Any]:
        """Project the batch-relevant settings from the active generation."""
        cfg = config if config is not None else getattr(self, "config", None)
        def _get(name, default):
            return getattr(cfg, name, default) if cfg is not None else default
        return {
            "enabled": bool(_get("batch_enabled", False)),
            "mode": str(_get("batch_execution_mode", "provider_default")),
            "max_job_size": int(_get("batch_max_job_size", 1000)),
            "max_active_jobs": int(_get("batch_max_active_jobs", 4)),
            "scheduling_priority": int(_get("batch_scheduling_priority", 2)),
            "budget_usd": float(_get("batch_budget_usd", 0.0)),
            "retention_seconds": float(_get("batch_retention_seconds", 0.0)),
            "client_permissions": dict(_get("batch_client_permissions", {}) or {}),
            "provider_permissions": dict(_get("batch_provider_permissions", {}) or {}),
        }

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

    def _resolve_batch_principal(self) -> Any:
        """Resolve the caller through the EXISTING identity/auth path.

        Reuses ``RequestCoordinator`` so a batch submission/read is
        authenticated and authorized exactly like an ordinary request:
        missing or invalid identity fails closed, and the plan carries the
        already-authorized principal and resolved environment.
        """
        from gateway.runtime.coordinator import RequestCoordinator
        coordinator = RequestCoordinator(self)
        generation = coordinator.prepare_request()
        resolved = coordinator.resolve_plan(generation)
        if isinstance(resolved, tuple):
            if resolved and resolved[0] == "route_error":
                self._send_route_error()
                return None
            _, status, code, message = resolved
            self._send_client_error(status, code, message)
            return None
        return resolved

    # -- serialization ------------------------------------------------------

    @staticmethod
    def _result_counts(results: Sequence[BatchRequestResult]) -> Dict[str, int]:
        counts = Counter(r.outcome.value for r in results)
        return {
            "total": len(results),
            "completed": counts.get(RequestOutcome.COMPLETED.value, 0),
            "failed": counts.get(RequestOutcome.FAILED.value, 0),
            "uncertain": counts.get(RequestOutcome.UNCERTAIN.value, 0),
            "cancelled": counts.get(RequestOutcome.CANCELLED.value, 0),
        }

    @staticmethod
    def _job_summary(record: Any) -> Dict[str, Any]:
        return {
            "job_id": record.job_id,
            "client": record.client,
            "provider": record.provider,
            "account": record.account,
            "environment": record.environment,
            "mode": record.mode.value,
            "state": record.state.value,
            "cancel_requested": record.cancel_requested,
            "request_count": record.request_count,
            "results": GatewayBatchMixin._result_counts(record.results),
            "usage": record.usage.to_dict(),
            "created_at": record.created_at,
            "updated_at": record.updated_at,
        }

    @staticmethod
    def _job_detail(record: Any) -> Dict[str, Any]:
        results = record.results
        truncated = len(results) > _DETAIL_RESULTS_CAP
        shown = [
            {
                "index": r.index,
                "outcome": r.outcome.value,
                "status": r.status,
                "provider": r.provider,
                "account": r.account,
                "model": r.model,
                "error_kind": r.error_kind,
                "error_code": r.error_code,
                "duration_ms": r.duration_ms,
                "usage": r.usage.to_dict(),
            }
            for r in results[:_DETAIL_RESULTS_CAP]
        ]
        return {
            "job_id": record.job_id,
            "client": record.client,
            "provider": record.provider,
            "account": record.account,
            "environment": record.environment,
            "mode": record.mode.value,
            "state": record.state.value,
            "idempotency_key": record.idempotency_key,
            "upstream_batch_id": record.upstream_batch_id,
            "cancel_requested": record.cancel_requested,
            "request_count": record.request_count,
            "requests": [
                {"index": item.get("index"), "model": item.get("model")}
                for item in (record.requests or [])
            ],
            "results": shown,
            "results_truncated": truncated,
            "result_summary": GatewayBatchMixin._result_counts(record.results),
            "usage": record.usage.to_dict(),
            "created_at": record.created_at,
            "updated_at": record.updated_at,
        }

    # -- control endpoints (status credential) ------------------------------

    def _prune_batch_terminal(self, service: Any, policy: Dict[str, Any]) -> None:
        retention = policy.get("retention_seconds", 0.0)
        if retention > 0:
            service.store.prune_terminal(time.time() - retention)

    def _handle_batch_control_list(self) -> None:
        if not self._authorize_control_endpoint():
            self._send_batch_error(
                401, "gateway_authentication_required",
                "A valid status credential is required.")
            return
        service = self._get_batch_service()
        config = self._active_config()
        policy = self._batch_policy(config)
        self._prune_batch_terminal(service, policy)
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
            "jobs": [self._job_summary(r) for r in page],
            "count": len(page),
            "limit": limit,
            "has_more": has_more,
            "next_cursor": str(page[-1].created_at) if (has_more and page) else None,
        }
        self._send_batch_json(200, payload)

    def _handle_batch_control_detail(self, job_id: str) -> None:
        if not self._authorize_control_endpoint():
            self._send_batch_error(
                401, "gateway_authentication_required",
                "A valid status credential is required.")
            return
        service = self._get_batch_service()
        self._prune_batch_terminal(service, self._batch_policy(self._active_config()))
        record = service.store.get_job(job_id)
        if record is None:
            self._send_batch_error(404, _NOT_FOUND_CODE,
                                   "No such batch job.")
            return
        self._send_batch_json(200, {
            "schema_version": 1, "job": self._job_detail(record)})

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
        config = self._active_config()
        policy = self._batch_policy(config)
        if not policy["enabled"]:
            self._send_batch_error(
                403, "batch_disabled",
                "Batch inference is disabled on this gateway. An operator "
                "must set LOCUS_BATCH_ENABLED=1 to enable it.")
            return
        if policy.get("budget_usd", 0.0) > 0:
            self._send_batch_error(
                501, "batch_budget_unsupported",
                "Batch budget enforcement is not implemented; a positive "
                "budget must not be treated as enforced.")
            return
        try:
            body = self._read_batch_body(required=True)
        except _BatchBodyError as exc:
            self._send_batch_error(exc.status, exc.code, str(exc))
            return
        try:
            data = json.loads(body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            self._send_batch_error(
                400, "invalid_batch_submission",
                "Batch submission body must be valid JSON.")
            return
        if not isinstance(data, Mapping):
            self._send_batch_error(
                400, "invalid_batch_submission",
                "Batch submission body must be a JSON object.")
            return
        environment = data.get("environment")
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
            mode = self._resolve_submission_mode(requested_mode, provider)
        except ValueError as exc:
            self._send_batch_error(
                400, "batch_submission_mode_rejected", str(exc))
            return
        if mode == BatchExecutionMode.NATIVE:
            self._send_batch_error(
                501, "batch_native_unsupported",
                "Native batch delegation is not available for this provider. "
                "Submit with mode 'gateway_managed' instead.")
            return
        resolver = getattr(self, "principal_resolver", None)
        if resolver is None or not hasattr(resolver, "resolve_cooperative"):
            self._send_batch_error(
                503, "batch_principal_unavailable",
                "Batch submission requires a principal resolver.")
            return
        principal = resolver.resolve_cooperative("dashboard-operator")
        try:
            submission = self._validate_submission(
                data, principal=principal.name, environment=environment,
                mode=mode)
        except ValueError as exc:
            self._send_batch_error(400, "invalid_batch_submission", str(exc))
            return
        service = self._get_batch_service()
        if policy["max_active_jobs"] > 0:
            active = service.active_job_count()
            if active >= policy["max_active_jobs"]:
                self._send_batch_error(
                    429, "batch_capacity_exceeded",
                    f"Too many active batch jobs ({active}/{policy['max_active_jobs']}).")
                return
        if policy["max_job_size"] > 0 and len(submission.requests) > policy["max_job_size"]:
            self._send_batch_error(
                400, "batch_too_large",
                f"Batch job carries {len(submission.requests)} requests; "
                f"the configured maximum is {policy['max_job_size']}.")
            return
        try:
            record, created = service.submit_job(
                submission=submission, principal=principal)
        except Exception as exc:
            from gateway.security.auth import (
                AuthenticationFailed, AuthorizationDenied, PrincipalError,
            )
            if isinstance(exc, AuthenticationFailed):
                self._send_batch_error(401, "invalid_batch_client", str(exc))
                return
            if isinstance(exc, AuthorizationDenied):
                self._send_batch_error(403, "batch_authorization_denied", str(exc))
                return
            if isinstance(exc, PrincipalError):
                self._send_batch_error(exc.status, exc.code, str(exc))
                return
            raise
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
        if created and record.mode == BatchExecutionMode.GATEWAY_MANAGED:
            self._dispatch_batch_job(
                record.job_id, list(submission.requests),
                principal=principal, environment=environment,
                selected_provider=submission.provider,
                selected_account=submission.account)

    # -- client-facing endpoints (client identity) --------------------------

    def _handle_batch_submit(self) -> None:
        plan = self._resolve_batch_principal()
        if plan is None:
            return
        principal = plan.principal
        environment = plan.route.environment
        config = getattr(self, "config", None)
        policy = self._batch_policy(config)
        if not policy["enabled"]:
            self._send_batch_error(
                403, "batch_disabled",
                "Batch inference is disabled on this gateway. An operator "
                "must set LOCUS_BATCH_ENABLED=1 to enable it.")
            return
        if policy.get("budget_usd", 0.0) > 0:
            self._send_batch_error(
                501, "batch_budget_unsupported",
                "Batch budget enforcement is not implemented; a positive "
                "budget must not be treated as enforced.")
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
            data = json.loads(body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            self._send_batch_error(
                400, "invalid_batch_submission",
                "Batch submission body must be valid JSON.")
            return
        if not isinstance(data, Mapping):
            self._send_batch_error(
                400, "invalid_batch_submission",
                "Batch submission body must be a JSON object.")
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
            mode = self._resolve_submission_mode(requested_mode, provider)
        except ValueError as exc:
            self._send_batch_error(
                400, "batch_submission_mode_rejected", str(exc))
            return
        if mode == BatchExecutionMode.NATIVE:
            # Native delegation is not implemented in this increment: a
            # native job would persist as PENDING forever, falsely implying
            # it is executing. Fail closed instead of accepting it.
            self._send_batch_error(
                501, "batch_native_unsupported",
                "Native batch delegation is not available for this provider. "
                "Submit with mode 'gateway_managed' instead.")
            return
        try:
            submission = self._validate_submission(
                data, principal=principal.name, environment=environment,
                mode=mode)
        except ValueError as exc:
            self._send_batch_error(400, "invalid_batch_submission", str(exc))
            return
        service = self._get_batch_service()
        if policy["max_active_jobs"] > 0:
            active = service.active_job_count()
            if active >= policy["max_active_jobs"]:
                self._send_batch_error(
                    429, "batch_capacity_exceeded",
                    f"Too many active batch jobs "
                    f"({active}/{policy['max_active_jobs']}).")
                return
        if policy["max_job_size"] > 0 and \
                len(submission.requests) > policy["max_job_size"]:
            self._send_batch_error(
                400, "batch_too_large",
                f"Batch job carries {len(submission.requests)} requests; "
                f"the configured maximum is {policy['max_job_size']}.")
            return
        try:
            record, created = service.submit_job(
                submission=submission, principal=principal)
        except Exception as exc:
            from gateway.security.auth import (
                AuthenticationFailed, AuthorizationDenied, PrincipalError,
            )
            if isinstance(exc, AuthenticationFailed):
                self._send_batch_error(401, "invalid_batch_client", str(exc))
                return
            if isinstance(exc, AuthorizationDenied):
                self._send_batch_error(403, "batch_authorization_denied", str(exc))
                return
            if isinstance(exc, PrincipalError):
                self._send_batch_error(exc.status, exc.code, str(exc))
                return
            raise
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
        if created and record.mode == BatchExecutionMode.GATEWAY_MANAGED:
            self._dispatch_batch_job(
                record.job_id, list(submission.requests),
                principal=principal, environment=environment,
                selected_provider=submission.provider,
                selected_account=submission.account)

    # -- execution dispatch -------------------------------------------------

    #: Test seam: when set on the handler class, dispatch uses this resolver
    #: (index, item) -> (adapter, target, credential) instead of resolving
    #: from the active generation. Production never sets it.
    _batch_execution_resolver: Any = None

    def _dispatch_batch_job(self, job_id: str, requests: Any,
                            *, principal: Any, environment: str,
                            selected_provider: str = "",
                            selected_account: str = "") -> None:
        """Start gateway-managed execution for a just-created job.

        Payloads live only in this transient dispatch frame (never in the
        durable store, telemetry, or logs). The daemon thread runs the
        admission-controlled executor; the job transitions PENDING ->
        RUNNING -> COMPLETED/FAILED/CANCELLED in the store, so a PENDING
        job is never reported as executing until the executor actually
        starts it.
        """
        service = self._get_batch_service()
        generation = getattr(self, "generation", None)
        if generation is None:
            try:
                from gateway.runtime.coordinator import RequestCoordinator
                generation = RequestCoordinator(self).prepare_request()
            except Exception:
                generation = None
        admission_controller = getattr(self, "admission_controller", None)
        resolver_override = getattr(self, "_batch_execution_resolver", None)
        permissions = getattr(principal, "permissions", None)
        policy = self._batch_policy(getattr(self, "config", None))
        priority = int(policy.get("scheduling_priority", 2))
        client = str(getattr(principal, "name", "") or "")

        def _resolve(index: int, item: Mapping[str, Any]):
            if resolver_override is not None:
                return resolver_override(index, item)
            return self._resolve_execution_context(
                item, principal=principal, environment=environment,
                generation=generation, permissions=permissions,
                selected_provider=selected_provider,
                selected_account=selected_account)

        def _run() -> None:
            try:
                service.run_gateway_managed(
                    job_id, requests=requests,
                    execution_resolver=_resolve,
                    admission_controller=admission_controller,
                    priority=priority, client=client)
            except Exception:
                # run_gateway_managed already durably marked the job FAILED;
                # never let the dispatch thread die silently without that
                # transition, and never retry here (replay risk).
                import sys as _sys
                import traceback as _traceback
                print(f"batch dispatch failed for job {job_id}: "
                      f"{_traceback.format_exc(limit=3)}", file=_sys.stderr)
                try:
                    current = service.store.get_job(job_id)
                    if current is not None and current.state not in (
                            BatchJobState.COMPLETED, BatchJobState.FAILED,
                            BatchJobState.CANCELLED):
                        service.store.update_state(job_id, BatchJobState.FAILED)
                except Exception:
                    pass

        thread = threading.Thread(
            target=_run, name=f"batch-{job_id[:12]}", daemon=True)
        thread.start()

    def _resolve_execution_context(self, item: Mapping[str, Any], *, principal: Any,
                                   environment: str, generation: Any,
                                   permissions: Any,
                                   selected_provider: str = "",
                                   selected_account: str = ""):
        """Resolve (adapter, target, credential) for one batch request.

        Reuses the existing owners: model routing
        (``resolve_executable_target``), adapter selection (generation
        provider/environment adapters), and credential binding
        (``resolve_credential_binding`` over the credential manager or the
        environment key). Fail-closed: any resolution failure raises and
        the executor records the request as failed without dispatch.

        Strict binding: when the submission selected a provider/account,
        the resolved target must match it exactly. A router decision that
        would execute against a different provider/account fails closed
        here rather than silently billing the wrong route.
        """
        from gateway.providers.types import ProviderCredential, ProviderTarget
        from gateway.router.execution import resolve_executable_target
        model = str(item.get("model") or "")
        router = getattr(generation, "model_router", None) if generation else None
        target = None
        if router is not None:
            decision = resolve_executable_target(
                router=router, requested_model=model,
                permissions=permissions, inbound_environment=environment)
            target = decision.target
        if target is None:
            # No router bound (legacy/test generation): bind the submitted
            # provider/account with the submitted model.
            provider = str(selected_provider or getattr(self, "provider_id", "") or environment)
            upstream = ""
            environments = getattr(self, "environments", {}) or {}
            upstream = environments.get(environment, "") or getattr(
                getattr(self, "config", None), "upstream", "")
            target = ProviderTarget(
                base_url=upstream, provider=provider,
                account=str(selected_account or getattr(principal, "name", "") or ""))
        if selected_provider and str(getattr(target, "provider", "") or "") != selected_provider:
            raise ValueError(
                f"batch execution binding mismatch: resolved provider "
                f"{getattr(target, 'provider', '')!r} differs from submitted "
                f"provider {selected_provider!r}")
        if selected_account:
            target_account = str(getattr(target, "account", "") or "")
            if target_account and target_account != selected_account:
                raise ValueError(
                    f"batch execution binding mismatch: resolved account "
                    f"{target_account!r} differs from submitted account "
                    f"{selected_account!r}")
            if not target_account:
                # Fill the submitted account so credential binding and
                # accounting name the selected account exactly.
                target = ProviderTarget(
                    base_url=getattr(target, "base_url", ""),
                    extra_headers=getattr(target, "extra_headers", {}),
                    provider=getattr(target, "provider", ""),
                    account=selected_account)
        provider_adapters = getattr(generation, "provider_adapters", None) or {}
        environment_adapters = getattr(generation, "environment_adapters", None) or {}
        adapter = None
        if target.provider in provider_adapters:
            adapter = provider_adapters[target.provider]
        elif environment in environment_adapters:
            adapter = environment_adapters[environment]
        if adapter is None:
            adapter = getattr(generation, "provider_adapter", None) if generation else None
        if adapter is None:
            from gateway.providers import get as provider_get
            adapter = provider_get(target.provider)
        manager = getattr(generation, "credential_manager", None) if generation else None
        from gateway.credentials.resolution import resolve_credential_binding
        binding = resolve_credential_binding(
            manager, target.provider, target.account or environment,
            environment, target.provider, allow_passthrough=False)
        credential = ProviderCredential(
            secret=binding.secret, provider=target.provider,
            account=target.account or "",
            managed_route=bool(getattr(binding, "lease", None) is not None))
        return adapter, target, credential

    def _handle_batch_get(self, job_id: str) -> None:
        plan = self._resolve_batch_principal()
        if plan is None:
            return
        service = self._get_batch_service()
        self._prune_batch_terminal(service, self._batch_policy())
        record = service.store.get_job(job_id)
        # Fail closed: another client's job is indistinguishable from a
        # missing job -- never confirm existence.
        if record is None or record.client != plan.principal.name:
            self._send_batch_error(404, _NOT_FOUND_CODE,
                                   "No such batch job.")
            return
        self._send_batch_json(200, {
            "schema_version": 1, "job": self._job_detail(record)})

    def _handle_batch_cancel(self, job_id: str) -> None:
        plan = self._resolve_batch_principal()
        if plan is None:
            return
        service = self._get_batch_service()
        record = service.store.get_job(job_id)
        if record is None or record.client != plan.principal.name:
            self._send_batch_error(404, _NOT_FOUND_CODE,
                                   "No such batch job.")
            return
        record, action = service.cancel_job(job_id)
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

    def _validate_submission(
        self, data: Mapping, *, principal: str, environment: str,
        mode: BatchExecutionMode,
    ) -> BatchSubmission:
        """Validate a parsed submission envelope into a BatchSubmission."""
        from uuid import uuid4
        provider = data.get("provider")
        account = data.get("account")
        idempotency_key = data.get("idempotency_key", "")
        requests = data.get("requests")
        if not isinstance(provider, str) or not provider or len(provider) > 96:
            raise ValueError("'provider' must be a non-empty string")
        if not isinstance(account, str) or not account or len(account) > 96:
            raise ValueError("'account' must be a non-empty string")
        if idempotency_key is None:
            idempotency_key = ""
        if not isinstance(idempotency_key, str) or len(idempotency_key) > 200:
            raise ValueError("'idempotency_key' must be a string <= 200 chars")
        if not isinstance(requests, list) or not requests:
            raise ValueError("'requests' must be a non-empty array")
        if any(not isinstance(item, Mapping) for item in requests):
            raise ValueError("every request must be a JSON object")
        # Secure bounded payload handling: each request is bounded in size
        # so one oversized item cannot exhaust memory during execution.
        # Contents are transient (execution frame only) and are reduced to
        # fingerprints before any durable write.
        for item in requests:
            try:
                size = len(json.dumps(dict(item), separators=(",", ":")).encode("utf-8"))
            except (TypeError, ValueError):
                raise ValueError("every request must be JSON-serializable")
            if size > 1_000_000:
                raise ValueError("each request must be at most 1MB serialized")
            model = item.get("model")
            if model is not None and (not isinstance(model, str) or len(model) > 200):
                raise ValueError("'model' must be a string <= 200 chars")
        return BatchSubmission(
            client=principal,
            environment=environment,
            provider=str(provider),
            account=str(account),
            idempotency_key=str(idempotency_key or ""),
            mode=mode,
            requests=[dict(item) for item in requests],
            job_id=str(uuid4().hex),
        )

    def _resolve_submission_mode(self, requested: Any, provider: str) -> BatchExecutionMode:
        """Resolve the effective execution mode against provider capabilities.

        The submission's ``mode`` (or the operator default) is resolved by the
        service against the provider's declared capabilities; an explicit
        ``native`` request for a provider without native batch support fails
        closed with :class:`BatchNotNativeCapable`.
        """
        from gateway.batch.service import BatchSubmissionService
        from gateway.providers import get as provider_get
        provider = str(provider or "")
        caps = None
        try:
            caps = provider_get(provider).capabilities()
        except Exception:
            # Unregistered/unknown provider: never claim a capability we
            # cannot verify. Mode resolution falls back to gateway-managed
            # unless an explicit native request is refused below.
            caps = None
        try:
            return BatchSubmissionService.resolve_execution_mode(
                requested or "", caps)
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


__all__ = ["GatewayBatchMixin", "_BatchBodyError"]