"""OpenRouter native batch executor (default-off, synthetic-tested).

Delegates a whole ``NATIVE`` batch job to OpenRouter's batch API
(``POST /api/v1/batches``, ``GET /api/v1/batches/{id}``). This module is
NOT wired into HTTP dispatch: native dispatch stays default-off until an
operator both declares ``FEATURE_NATIVE_BATCH`` on the provider AND
allowlists it via ``LOCUS_BATCH_NATIVE_PROVIDERS``, and the executor is
explicitly constructed with a managed credential resolver.

Design, per the batch contracts in ``gateway/batch/README.md``:

- One model + one endpoint per batch (chat/responses/messages/embeddings).
  Requests with unsupported or feature-dropping fields (streaming,
  session/conversation affinity, prompt-cache keys, ZDR requirements,
  per-request provider/model overrides) are rejected, never silently
  dropped.
- OpenRouter batch data is retained (30 days), so batch is incompatible
  with ZDR: any ZDR requirement fails closed with a typed error.
- Submit is a durable CAS claim (PENDING -> SUBMITTING) BEFORE any
  provider call; the upstream id is persisted (SUBMITTING -> QUEUED)
  immediately on acceptance. A SUBMITTING job with no upstream id on
  entry is a crash window -> UNCERTAIN, never resubmitted.
- Poll maps provider statuses to the durable state machine; truncated
  or unmappable results -> UNCERTAIN, never partial-complete.
- OpenRouter has no cancel for an accepted batch that this executor
  relies on: cancel only sets ``cancellation_requested``; the job stays
  QUEUED/RUNNING until the provider reaches a terminal status, and is
  never reported locally-cancelled.

Transport and credential resolution are injected so tests run entirely
against synthetic loopback fixtures; no live provider traffic occurs in
this package's tests. The default transport uses the existing provider
adapter ``send`` boundary with a managed credential (no client headers
are forwarded; session pinning is interactive-only and no cache-affinity
assumption is made).
"""
from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from gateway.batch.job import (
    BatchExecutionMode, BatchJobRecord, BatchJobState, BatchRequestResult,
    JobUsageSummary, RequestOutcome, UsageFigure, UsageProvenance,
)
from gateway.batch.native_common import (
    BatchBudgetNotConfigured,
    BatchCredentialUnavailable,
    BatchHeadroomNotConfigured,
    BatchHeadroomUnavailable,
    BatchNativeValidationError,
    BatchPrivacyMismatch,
    BatchProviderRetryableError,
    BatchProviderTerminalError,
    BatchResultArtifactError,
    BatchUpstreamNotFound,
    authority_from_runtime as _authority_from_runtime,
    find_rejected_key,
)
from gateway.batch.store import BatchExecutorAuthority, BatchJobStore
from gateway.batch.service import (
    BatchJobAlreadyClaimed, BatchJobNotFound, BatchNotNativeCapable,
    BatchSubmissionService,
)

OPENROUTER_PROVIDER = "openrouter"
OPENROUTER_BATCH_BASE = "https://openrouter.ai/api/v1"

#: OpenRouter batch endpoint shapes -> wire path suffix.
ENDPOINT_PATHS = {
    "chat": "/v1/chat/completions",
    "responses": "/v1/responses",
    "messages": "/v1/messages",
    "embeddings": "/v1/embeddings",
}

#: Provider statuses that are not terminal.
_NONTERMINAL = frozenset({"validating", "in_progress", "finalizing", "cancelling"})
_TERMINAL = frozenset({"completed", "failed", "expired", "cancelled"})

#: Request-body keys whose presence would require a feature OpenRouter
#: batch cannot preserve (streaming, session affinity, prompt-cache
#: affinity) or a routing/privacy override this executor must not drop.
_REJECTED_KEYS = frozenset({
    "stream", "session_id", "session", "conversation", "conversation_id",
    "prompt_cache_key", "cache_affinity", "callback_url", "webhook_url",
})


Transport = Callable[[str, str, Mapping[str, str], bytes], Tuple[int, Mapping[str, str], bytes]]


def _contains_zdr(node: Any) -> bool:
    from gateway.batch.native_common import contains_zdr
    return contains_zdr(node)


def _usage_from_body(body: Any) -> JobUsageSummary:
    """Extract KNOWN token usage from a provider result body, else UNKNOWN."""
    if not isinstance(body, Mapping):
        return JobUsageSummary(
            input_tokens=UsageFigure.unknown(),
            output_tokens=UsageFigure.unknown(),
            cost_usd=UsageFigure.unknown(),
            cost_micros=UsageFigure.unknown())
    usage = body.get("usage")
    if not isinstance(usage, Mapping):
        return JobUsageSummary(
            input_tokens=UsageFigure.unknown(),
            output_tokens=UsageFigure.unknown(),
            cost_usd=UsageFigure.unknown(),
            cost_micros=UsageFigure.unknown())

    def figure(*names: str) -> UsageFigure:
        for name in names:
            value = usage.get(name)
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                return UsageFigure(value, UsageProvenance.KNOWN)
        return UsageFigure.unknown()

    return JobUsageSummary(
        input_tokens=figure("prompt_tokens", "input_tokens"),
        output_tokens=figure("completion_tokens", "output_tokens"),
        cost_usd=UsageFigure.unknown(),
        cost_micros=UsageFigure.unknown())


@dataclass
class OpenRouterNativeBatchExecutor:
    """Native OpenRouter batch executor. Default-off; construct explicitly.

    ``budget_reserver`` (optional) is a callable
    ``(client, provider, account, amount_micros) -> hold`` where the hold
    has ``release()``; it must reuse the existing accounting authority
    (``gateway.accounting``), never a second ledger. When
    ``budget_usd > 0`` a reserver AND a priced estimate are mandatory:
    without them the executor fails closed before any provider call.
    ``headroom_guard`` (optional) is a callable ``(job) -> None`` that
    raises when foreground headroom is unavailable; it is only consulted
    when ``require_foreground_headroom`` is True.
    """

    store: BatchJobStore
    provider_caps: Any = None
    native_providers: Tuple[str, ...] = ()
    principal: Any = None
    base_url: str = OPENROUTER_BATCH_BASE
    transport: Optional[Transport] = None
    credential_resolver: Optional[Callable[[str, str, str], Any]] = None
    credential_manager: Any = None
    budget_usd: float = 0.0
    budget_reserver: Optional[Callable[..., Any]] = None
    budget_guard: Any = None
    accounting_service: Any = None
    estimate_micros: Optional[int] = None
    require_foreground_headroom: bool = False
    headroom_guard: Optional[Callable[..., Any]] = None
    require_zdr: bool = False
    max_polls: int = 100
    authority: Optional[BatchExecutorAuthority] = None
    max_submit_retries: int = 3
    _budgets: Dict[str, Any] = field(default_factory=dict)

    # -- authority ---------------------------------------------------------

    @classmethod
    def authority_from_runtime(cls, runtime_generation: Any, *,
                                 executor_id: str = "openrouter-native-batch") -> BatchExecutorAuthority:
        """Derive executor authority from a pinned RuntimeGeneration.

        Requires ``isinstance(runtime_generation, RuntimeGeneration)``
        AND a ``BatchExecutorAuthority`` (``isinstance``-checked) in its
        ``controllers["batch_executor"]`` slot. Duck-typed lookalikes
        and caller-supplied shapes fail closed.
        """
        try:
            return _authority_from_runtime(
                runtime_generation, executor_id=executor_id)
        except Exception as exc:
            from gateway.batch.native_common import (
                BatchNativeValidationError as _Shared)
            if isinstance(exc, _Shared):
                raise BatchNativeValidationError(str(exc)) from exc
            raise

    def _require_authority(self) -> BatchExecutorAuthority:
        if self.authority is None:
            raise BatchNativeValidationError(
                "native executor requires BatchExecutorAuthority derived from "
                "a pinned RuntimeGeneration (authority_from_runtime)")
        return self.authority

    # -- validation ---------------------------------------------------------

    def validate_enablement(self, record: BatchJobRecord) -> None:
        """FEATURE_NATIVE_BATCH + operator allowlist + provider/account scope."""
        if record.provider != OPENROUTER_PROVIDER:
            raise BatchNotNativeCapable(
                f"OpenRouter native executor only serves provider {OPENROUTER_PROVIDER!r}, "
                f"got {record.provider!r}")
        if record.mode != BatchExecutionMode.NATIVE:
            raise BatchNotNativeCapable("job mode is not NATIVE")
        from gateway.providers.types import FEATURE_NATIVE_BATCH
        declared = bool(self.provider_caps is not None
                        and self.provider_caps.has_feature(FEATURE_NATIVE_BATCH))
        if not declared:
            raise BatchNotNativeCapable(
                "provider does not declare FEATURE_NATIVE_BATCH")
        allowlist = {str(p).strip().lower() for p in (self.native_providers or ()) if str(p).strip()}
        if record.provider.lower() not in allowlist:
            raise BatchNotNativeCapable(
                f"provider {record.provider!r} is not in the operator native allowlist")
        # Principal provider/account scope, reusing the shared policy.
        BatchSubmissionService.authorize_submission(
            self.principal, provider=record.provider, account=record.account)

    def validate_requests(self, requests: Sequence[Any], *,
                          model: str, endpoint: str) -> List[Dict[str, Any]]:
        """Validate one-model/one-endpoint shape; reject feature-dropping fields."""
        if self.require_zdr:
            raise BatchPrivacyMismatch(
                "OpenRouter batch retains data and cannot honour ZDR; "
                "ZDR-required native batch submissions fail closed")
        if endpoint not in ENDPOINT_PATHS:
            raise BatchNativeValidationError(
                f"unsupported native batch endpoint {endpoint!r}: "
                f"valid endpoints are {sorted(ENDPOINT_PATHS)}")
        if not model or not isinstance(model, str):
            raise BatchNativeValidationError("native batch requires a pinned model")
        items = list(requests or [])
        if not items:
            raise BatchNativeValidationError("native batch requires at least one request")
        bodies: List[Dict[str, Any]] = []
        for index, item in enumerate(items):
            if not isinstance(item, Mapping):
                raise BatchNativeValidationError(f"request {index} is not an object")
            body = dict(item)
            # Reject unsupported feature keys at ANY nesting level.
            rejected = find_rejected_key(body)
            if rejected is not None:
                raise BatchNativeValidationError(
                    f"request {index}: field {rejected!r} is not supported by "
                    "OpenRouter native batch and must not be silently dropped")
            if _contains_zdr(body):
                raise BatchPrivacyMismatch(
                    f"request {index}: ZDR was requested, but OpenRouter batch "
                    "retains data (30 days) and cannot honour ZDR")
            body_model = body.get("model")
            if body_model is not None and body_model != model:
                raise BatchNativeValidationError(
                    f"request {index}: model {body_model!r} does not match the "
                    f"batch-pinned model {model!r} (one model per batch)")
            try:
                json.dumps(body)
            except (TypeError, ValueError) as exc:
                raise BatchNativeValidationError(
                    f"request {index}: body is not JSON-serializable") from exc
            bodies.append(body)
        return bodies

    def build_submit_payload(self, requests: Sequence[Any], *,
                             model: str, endpoint: str) -> Dict[str, Any]:
        """Serialize the OpenRouter submit body (field order is significant)."""
        bodies = self.validate_requests(requests, model=model, endpoint=endpoint)
        return {
            "endpoint": ENDPOINT_PATHS[endpoint],
            "model": model,
            "requests": [
                {"custom_id": f"req-{index}", "body": body}
                for index, body in enumerate(bodies)
            ],
        }

    # -- credential / transport ---------------------------------------------

    def _resolve_credential(self, record: BatchJobRecord) -> Any:
        """Resolve the managed credential for the exact provider/account."""
        from gateway.providers.types import ProviderCredential
        if self.credential_resolver is not None:
            resolved = self.credential_resolver(
                record.provider, record.account, record.environment)
            if isinstance(resolved, ProviderCredential):
                credential = resolved
            elif isinstance(resolved, str):
                credential = ProviderCredential(
                    secret=resolved, provider=record.provider,
                    account=record.account, managed_route=True)
            else:
                credential = ProviderCredential(
                    secret=str(getattr(resolved, "secret", "") or ""),
                    provider=record.provider, account=record.account,
                    managed_route=True)
        elif self.credential_manager is not None:
            from gateway.credentials.resolution import resolve_managed_credential
            _record, secret = resolve_managed_credential(
                self.credential_manager, record.provider, record.account,
                record.environment, record.provider)
            credential = ProviderCredential(
                secret=secret or "", provider=record.provider,
                account=record.account, managed_route=True)
        else:
            from gateway.credentials.credential_environment import resolve_upstream_credential
            secret = resolve_upstream_credential(record.environment, record.provider)
            credential = ProviderCredential(
                secret=secret or "", provider=record.provider,
                account=record.account, managed_route=True)
        if not credential.secret:
            raise BatchCredentialUnavailable(
                f"no managed credential for ({record.provider}, {record.account}) "
                f"in environment {record.environment!r}")
        if credential.provider and credential.provider != record.provider:
            raise BatchCredentialUnavailable("credential provider mismatch")
        if credential.account and credential.account != record.account:
            raise BatchCredentialUnavailable("credential account mismatch")
        return credential

    def _headers(self, credential: Any) -> Dict[str, str]:
        # Managed credential only; no client headers are ever forwarded.
        return {
            "Authorization": f"Bearer {credential.secret}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    def _send(self, method: str, path: str, credential: Any,
              body_obj: Optional[Dict[str, Any]] = None) -> Tuple[int, Any]:
        url = self.base_url.rstrip("/") + path
        headers = self._headers(credential)
        if self.transport is not None:
            raw = json.dumps(body_obj).encode("utf-8") if body_obj is not None else b""
            status, _resp_headers, resp_body = self.transport(method, url, headers, raw)
            try:
                parsed = json.loads(resp_body.decode("utf-8")) if resp_body else None
            except (UnicodeDecodeError, json.JSONDecodeError):
                parsed = None
            return int(status), parsed
        # Default: existing provider adapter send boundary.
        from gateway.providers.openrouter import OpenRouterAdapter
        from gateway.providers.types import ProviderRequest, ProviderTarget
        adapter = OpenRouterAdapter()
        # Batch paths are relative to the /api/v1 base; the adapter's
        # chat-path composition is not used for batch endpoints.
        target = ProviderTarget(base_url=self.base_url, provider=OPENROUTER_PROVIDER)
        raw = json.dumps(body_obj).encode("utf-8") if body_obj is not None else b""
        request = ProviderRequest(method, url, headers, raw)
        execution = adapter.send(request, timeout=60.0)
        response = execution.response
        if response is None:  # pragma: no cover - transport invariant
            raise BatchProviderRetryableError("empty provider response", status=0)
        try:
            parsed = json.loads(response.body.decode("utf-8")) if response.body else None
        except (UnicodeDecodeError, json.JSONDecodeError):
            parsed = None
        return int(response.status), parsed

    # -- budget / headroom ----------------------------------------------------

    def _reserve_budget(self, record: BatchJobRecord) -> Any:
        """Reserve priced budget before submit (existing accounting only).

        New path: ``budget_guard``/``accounting_service`` reserves
        atomically in the existing BudgetGuard/ledger and returns a
        :class:`gateway.batch.budget.BatchBudget` that settles on
        terminal poll. Legacy path: a caller-supplied ``budget_reserver``
        callable returning a hold with ``release()`` (released after
        submit; retained for compatibility).
        """
        if isinstance(self.budget_usd, bool) or not isinstance(self.budget_usd, (int, float)):
            raise BatchBudgetNotConfigured(
                f"batch budget must be numeric, got {self.budget_usd!r}")
        if not math.isfinite(float(self.budget_usd)) or float(self.budget_usd) < 0:
            raise BatchBudgetNotConfigured(
                f"batch budget must be finite and >= 0, got {self.budget_usd!r}")
        if (float(self.budget_usd) <= 0 and self.budget_guard is None
                and self.accounting_service is None):
            return None  # unbounded: no reservation (documented gate)
        staged = None
        if self.store is not None and hasattr(self.store, "get_staged_payload_for_executor"):
            try:
                staged = self.store.get_staged_payload_for_executor(
                    record.job_id, authority=self.authority, executor=self)
            except Exception:
                staged = None
        if self.budget_guard is not None or self.accounting_service is not None or float(self.budget_usd) > 0:
            from gateway.batch.budget import reserve_batch_budget
            model_to_reserve = ""
            if staged:
                models = {str(r.get("model") or "").strip() for r in staged if isinstance(r, dict)}
                models.discard("")
                if len(models) == 1:
                    model_to_reserve = next(iter(models))
            budget = reserve_batch_budget(
                job_id=record.job_id, client=record.client,
                provider=record.provider, account=record.account,
                model=model_to_reserve, estimate_micros=self.estimate_micros,
                budget_usd=float(self.budget_usd),
                budget_guard=self.budget_guard,
                accounting_service=self.accounting_service,
                store=self.store, requests=staged)
            if budget is not None:
                self._budgets[record.job_id] = budget
            return budget
        if self.budget_reserver is None:
            raise BatchBudgetNotConfigured(
                "a priced batch budget is configured but no budget reserver "
                "(existing accounting authority) is wired; failing closed")
        if self.estimate_micros is None:
            raise BatchBudgetNotConfigured(
                "a priced batch budget is configured but no priced estimate "
                "is available; unpriced spend cannot be reserved")
        if isinstance(self.estimate_micros, bool) or not isinstance(self.estimate_micros, int) \
                or self.estimate_micros < 0:
            raise BatchBudgetNotConfigured(
                f"estimate_micros must be a non-negative int, got {self.estimate_micros!r}")
        return self.budget_reserver(
            record.client, record.provider, record.account, self.estimate_micros)

    def _settle_budget(self, job_id: str, *, usage: Any = None,
                       results: Any = None, terminal: str = "") -> None:
        """Settle a priced reservation on terminal poll (idempotent)."""
        budget = self._budgets.pop(job_id, None)
        if budget is None and self.store is not None and hasattr(self.store, "get_budget_reservation"):
            res = self.store.get_budget_reservation(job_id)
            if res is not None and res.get("status") == "reserved":
                from decimal import Decimal
                from gateway.batch.budget import BatchBudget
                guard = self.budget_guard
                ledger = None
                if self.accounting_service is not None:
                    guard = guard or getattr(self.accounting_service, "guard", None)
                    ledger = getattr(self.accounting_service, "ledger", None)
                if ledger is None and guard is not None:
                    ledger = getattr(guard, "_ledger", None)
                hold = None
                if guard is not None:
                    with getattr(guard, "_lock"):
                        for h in getattr(guard, "_holds", ()):
                            if getattr(h, "reservation_id", "") == res.get("reservation_id"):
                                hold = h
                                break
                budget = BatchBudget(
                    hold=hold, guard=guard, job_id=job_id, client=res["client"],
                    provider=res["provider"], account=res["account"], model=res["model"],
                    estimate_micros=res["estimate_micros"], amount=Decimal(res["amount_usd"]),
                    ledger=ledger, store=self.store, accounting_service=self.accounting_service)
        if budget is None:
            return
        if terminal == "completed" and (usage is not None or results is not None):
            budget.settle(usage, results=results, terminal=terminal)
            return
        # Cancel/expire/failed: reconcile the KNOWN spent portion.
        in_tok = out_tok = None
        if results:
            ins, outs = [], []
            for r in results:
                u = getattr(r, "usage", None)
                if u is None:
                    continue
                if (u.input_tokens.provenance == UsageProvenance.KNOWN
                        and u.input_tokens.value is not None
                        and u.output_tokens.provenance == UsageProvenance.KNOWN
                        and u.output_tokens.value is not None):
                    ins.append(int(u.input_tokens.value))
                    outs.append(int(u.output_tokens.value))
            if ins:
                in_tok, out_tok = sum(ins), sum(outs)
        budget.settle_partial(input_tokens=in_tok, output_tokens=out_tok,
                              results=results,
                              terminal=terminal or "terminal")

    def _acquire_headroom(self, record: BatchJobRecord) -> Any:
        """Hold a foreground-preserving slot across the provider handoff.

        Returns a permit holding the background submission's own
        admitted reservation from the shared admission authority
        (released by the submitter as soon as the provider outcome is
        determined), or ``None`` when headroom is not required or the
        guard itself is disabled (no-op). Fails closed typed when
        headroom is required but no admission-authorized guard (one with
        ``acquire()``) is wired: a check-only guard cannot span the
        handoff, so it is refused rather than silently downgraded to.
        """
        if not self.require_foreground_headroom:
            return None
        if self.headroom_guard is None:
            raise BatchHeadroomNotConfigured(
                "foreground headroom reservation is required but no headroom "
                "guard (existing admission authority) is wired; failing closed")
        acquire = getattr(self.headroom_guard, "acquire", None)
        if not callable(acquire):
            raise BatchHeadroomNotConfigured(
                "foreground headroom reservation is required but the wired "
                "guard cannot issue an admission-authorized submission "
                "permit (no acquire); check-only guards cannot span the "
                "submission handoff; failing closed")
        return acquire(record)

    def _check_headroom(self, record: BatchJobRecord) -> None:
        """Probe-only compatibility: acquire a permit and release it at once.

        Never used by the submit path (which holds the permit across
        the provider handoff via :meth:`_acquire_headroom`).
        """
        permit = self._acquire_headroom(record)
        if permit is None:
            return None
        try:
            return None
        finally:
            permit.release()

    # -- submit / poll ---------------------------------------------------------

    def submit(self, job_id: str, *, model: str, endpoint: str) -> BatchJobRecord:
        """CAS-claim, budget-reserve, submit, persist upstream id -> QUEUED."""
        authority = self._require_authority()
        record = self.store.get_job(job_id)
        if record is None:
            raise BatchJobNotFound(job_id)
        self.validate_enablement(record)
        if record.state in (BatchJobState.QUEUED,) and record.upstream_batch_id:
            return record  # idempotent duplicate submit: never resubmit
        if record.state == BatchJobState.SUBMITTING and record.upstream_batch_id:
            self.store.update_state(job_id, BatchJobState.QUEUED)
            return self.store.get_job(job_id)  # type: ignore[return-value]
        retrying = False
        if record.state != BatchJobState.PENDING:
            # SUBMITTING without an id: a crash window (attempts == 0,
            # no provider answer ever recorded) is UNCERTAIN and never
            # resubmitted. A SUBMITTING job with recorded retryable
            # answers (attempts > 0) was provably NOT dispatched, so it
            # stays claimable within the retry budget.
            if record.state == BatchJobState.SUBMITTING:
                if int(record.submit_attempts or 0) >= max(1, self.max_submit_retries):
                    self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                    raise BatchJobNotFound(
                        f"job {job_id!r} exhausted its submit retry budget; "
                        "marked UNCERTAIN and never resubmitted")
                if int(record.submit_attempts or 0) == 0:
                    self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                    raise BatchJobNotFound(
                        f"job {job_id!r} is SUBMITTING with no upstream id and "
                        "no recorded retryable answer (crash window); "
                        "marked UNCERTAIN and never resubmitted")
                retrying = True
            else:
                raise BatchJobAlreadyClaimed(job_id)
        if retrying:
            claimed = record
        else:
            claimed = self.store.claim_submission(job_id)
            if claimed is None:
                raise BatchJobAlreadyClaimed(job_id)
        hold = None
        budget = None
        permit = None
        try:
            try:
                if not retrying:
                    permit = self._acquire_headroom(claimed)
                    hold = self._reserve_budget(claimed)
                    if job_id in self._budgets:
                        budget = self._budgets[job_id]
                        hold = None  # BatchBudget settles on terminal poll
                staged = self.store.get_staged_payload_for_executor(
                    job_id, authority=authority)
                if staged is None:
                    self.store.update_state(job_id, BatchJobState.FAILED)
                    raise BatchNativeValidationError(
                        "no staged payload available for the claimed job")
                payload = self.build_submit_payload(staged, model=model, endpoint=endpoint)
                credential = self._resolve_credential(claimed)
            except Exception:
                if not retrying:
                    if budget is not None:
                        budget.release_unspent()
                    self.store.update_state(job_id, BatchJobState.FAILED)
                raise
            try:
                status, parsed = self._send(
                    "POST", "/batches", credential, body_obj=payload)
            except BatchProviderRetryableError:
                raise
            except Exception as exc:
                # No response: dispatch cannot be excluded -> UNCERTAIN.
                if budget is not None:
                    budget.settle_partial(
                        input_tokens=None, output_tokens=None,
                        terminal="uncertain")
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                raise BatchProviderRetryableError(
                    f"batch submit transport failure: {exc}", status=0) from exc
            if status in (202, 200) and isinstance(parsed, Mapping) and parsed.get("id"):
                upstream_id = str(parsed["id"])
                self.store.update_state(
                    job_id, BatchJobState.QUEUED, upstream_batch_id=upstream_id)
                return self.store.get_job(job_id)  # type: ignore[return-value]
            if status == 429:
                # Proven rejection before execution: no batch was created upstream.
                # Record the attempt; the job stays SUBMITTING and
                # claimable until the retry budget is exhausted.
                attempts = self.store.record_submit_retryable(job_id)
                if attempts >= max(1, self.max_submit_retries):
                    self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                    if budget is not None:
                        budget.settle_partial(
                            input_tokens=None, output_tokens=None,
                            terminal="submit_retry_exhausted")
                    raise BatchProviderRetryableError(
                        f"batch submit retry budget exhausted ({attempts} "
                        f"retryable answers); job marked UNCERTAIN",
                        status=status)
                raise BatchProviderRetryableError(
                    f"batch submit rate-limited with status 429 "
                    f"(attempt {attempts}/{self.max_submit_retries}; job "
                    "stays SUBMITTING and claimable)", status=status)
            if 500 <= status < 600:
                # Ambiguous submit failure: upstream may have accepted the batch
                # before failing to return the HTTP response. Resubmitting risks
                # duplicate execution. Mark UNCERTAIN and retain conservative liability.
                if budget is not None:
                    budget.settle_partial(
                        input_tokens=None, output_tokens=None,
                        terminal="uncertain_submit_5xx")
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                raise BatchProviderRetryableError(
                    f"batch submit returned ambiguous 5xx status {status}; "
                    "marked UNCERTAIN to prevent duplicate submission",
                    status=status)
            if 400 <= status < 500:
                if budget is not None:
                    budget.release_unspent()  # provably not dispatched
                self.store.update_state(job_id, BatchJobState.FAILED)
                raise BatchProviderTerminalError(
                    f"batch submit rejected with status {status}")
            # Malformed acceptance (2xx without an id): cannot prove outcome.
            self.store.update_state(job_id, BatchJobState.UNCERTAIN)
            raise BatchProviderRetryableError(
                f"batch submit returned status {status} without a batch id", status=status)
        finally:
            # The permit covers the handoff only: release it as soon as
            # the provider outcome is determined, on every path, so no
            # worker slot is held for the remote batch lifetime (the
            # remote job is tracked by the batch supervisor from here).
            if permit is not None:
                try:
                    permit.release()
                except Exception:
                    pass
            if hold is not None:
                try:
                    hold.release()
                except Exception:
                    pass

    def poll_once(self, job_id: str) -> BatchJobRecord:
        """Poll the provider once and advance the durable state machine."""
        authority = self._require_authority()
        del authority  # poll needs a credential, not staged payload
        record = self.store.get_job(job_id)
        if record is None:
            raise BatchJobNotFound(job_id)
        self.validate_enablement(record)
        if record.state in (BatchJobState.COMPLETED, BatchJobState.FAILED,
                            BatchJobState.CANCELLED, BatchJobState.UNCERTAIN):
            return record
        if not record.upstream_batch_id:
            if record.state in (BatchJobState.QUEUED, BatchJobState.RUNNING):
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                return self.store.get_job(job_id)  # type: ignore[return-value]
            raise BatchJobAlreadyClaimed(job_id)
        credential = self._resolve_credential(record)
        try:
            status, parsed = self._send(
                "GET", f"/batches/{record.upstream_batch_id}", credential)
        except Exception as exc:
            raise BatchProviderRetryableError(
                f"batch poll transport failure: {exc}", status=0) from exc
        if status == 404:
            self.store.update_state(job_id, BatchJobState.UNCERTAIN)
            raise BatchUpstreamNotFound(
                f"upstream batch {record.upstream_batch_id!r} not found for "
                "this credential (ownership): job marked UNCERTAIN")
        if status == 429 or 500 <= status < 600:
            raise BatchProviderRetryableError(
                f"batch poll returned retryable status {status}", status=status)
        if not isinstance(parsed, Mapping):
            raise BatchProviderRetryableError(
                f"batch poll returned unparseable body (status {status})", status=status)
        provider_status = str(parsed.get("status") or "").lower()
        if provider_status in _NONTERMINAL:
            if provider_status == "in_progress" and record.state == BatchJobState.QUEUED:
                self.store.update_state(job_id, BatchJobState.RUNNING)
            return self.store.get_job(job_id)  # type: ignore[return-value]
        if provider_status not in _TERMINAL:
            raise BatchProviderRetryableError(
                f"batch poll returned unknown status {provider_status!r}", status=status)
        # Terminal provider status.
        if provider_status == "cancelled":
            self._settle_budget(job_id, results=record.results, terminal="cancelled")
            self.store.update_state(job_id, BatchJobState.CANCELLED)
            return self.store.get_job(job_id)  # type: ignore[return-value]
        if provider_status in ("failed", "expired"):
            self._settle_budget(job_id, results=record.results, terminal=provider_status)
            self.store.update_state(job_id, BatchJobState.FAILED)
            return self.store.get_job(job_id)  # type: ignore[return-value]
        # completed: results must map exactly, or the job is UNCERTAIN.
        results = parsed.get("results")
        expected = record.request_count or len(record.requests)
        if not isinstance(results, list) or len(results) != expected:
            self.store.update_state(job_id, BatchJobState.UNCERTAIN)
            return self.store.get_job(job_id)  # type: ignore[return-value]
        mapped: Dict[int, BatchRequestResult] = {}
        for item in results:
            if not isinstance(item, Mapping):
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                return self.store.get_job(job_id)  # type: ignore[return-value]
            custom_id = str(item.get("custom_id") or "")
            if not custom_id.startswith("req-"):
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                return self.store.get_job(job_id)  # type: ignore[return-value]
            try:
                index = int(custom_id[len("req-"):])
            except ValueError:
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                return self.store.get_job(job_id)  # type: ignore[return-value]
            if index in mapped or not (0 <= index < expected):
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                return self.store.get_job(job_id)  # type: ignore[return-value]
            response = item.get("response")
            error = item.get("error")
            if isinstance(response, Mapping) and response.get("status_code") is not None:
                code = int(response.get("status_code") or 0)
                body = response.get("body") if isinstance(response.get("body"), Mapping) else {}
                if 200 <= code < 300:
                    mapped[index] = BatchRequestResult(
                        index=index, outcome=RequestOutcome.COMPLETED, status=code,
                        provider=record.provider, account=record.account,
                        model=str(body.get("model") or ""),
                        upstream_id=str(response.get("request_id") or ""),
                        evidence="native_batch_completed",
                        usage=_usage_from_body(body))
                else:
                    mapped[index] = BatchRequestResult(
                        index=index, outcome=RequestOutcome.FAILED, status=code,
                        provider=record.provider, account=record.account,
                        model=str(body.get("model") or ""),
                        error_kind="provider_error", evidence="native_batch_request_failed")
            elif error is not None:
                mapped[index] = BatchRequestResult(
                    index=index, outcome=RequestOutcome.FAILED, status=0,
                    provider=record.provider, account=record.account,
                    error_kind="provider_error", evidence="native_batch_request_failed")
            else:
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                return self.store.get_job(job_id)  # type: ignore[return-value]
        if sorted(mapped) != list(range(expected)):
            self.store.update_state(job_id, BatchJobState.UNCERTAIN)
            return self.store.get_job(job_id)  # type: ignore[return-value]
        ordered = [mapped[index] for index in range(expected)]
        self.store.replace_results(job_id, ordered)
        usage = BatchSubmissionService._aggregate_usage(ordered)
        self.store.set_usage(job_id, usage)
        # Bounded owner-only result artifact: content-free projection of
        # the mapped results (never raw response bodies).
        artifact = {
            "job_id": job_id, "upstream_batch_id": record.upstream_batch_id,
            "results": [
                {"index": r.index, "outcome": r.outcome.value, "status": r.status,
                 "model": r.model, "upstream_id": r.upstream_id,
                 "error_kind": r.error_kind,
                 "usage": r.usage.to_dict()}
                for r in ordered
            ],
            "usage": usage.to_dict(),
        }
        try:
            self.store.save_result_artifact(job_id, record.client, artifact)
        except Exception as exc:
            # Artifact failure is SURFACED typed, never swallowed: the
            # job reconciles to UNCERTAIN instead of COMPLETED-without-
            # results, and the caller sees BatchResultArtifactError.
            self._settle_budget(job_id, usage=usage, results=ordered, terminal="artifact_failed")
            self.store.update_state(job_id, BatchJobState.UNCERTAIN)
            raise BatchResultArtifactError(
                f"failed to save result artifact for job {job_id!r}: {exc}"
            ) from exc
        self._settle_budget(job_id, usage=usage, results=ordered, terminal="completed")
        self.store.update_state(job_id, BatchJobState.COMPLETED)
        return self.store.get_job(job_id)  # type: ignore[return-value]

    def poll_until_terminal(self, job_id: str, *,
                            max_polls: Optional[int] = None) -> BatchJobRecord:
        """Poll (bounded) until a terminal/uncertain state is reached."""
        limit = self.max_polls if max_polls is None else max_polls
        record = self.poll_once(job_id)
        polls = 1
        while record.state in (BatchJobState.QUEUED, BatchJobState.RUNNING) and polls < limit:
            record = self.poll_once(job_id)
            polls += 1
        return record

    def request_cancel(self, job_id: str) -> Tuple[Optional[BatchJobRecord], str]:
        """OpenRouter no-cancel: flag only, never locally-cancelled.

        Sets ``cancellation_requested``; the job stays QUEUED/RUNNING
        until the provider reaches a terminal status.
        """
        record = self.store.get_job(job_id)
        if record is None:
            return None, "not_found"
        if record.state in (BatchJobState.COMPLETED, BatchJobState.FAILED,
                            BatchJobState.CANCELLED):
            return record, "terminal"
        if record.state == BatchJobState.PENDING:
            # No upstream work possible yet: local cancel via the owner.
            updated = self.store.cancel_pending(job_id)
            if updated is not None and updated.state == BatchJobState.CANCELLED:
                return updated, "cancelled"
        updated = self.store.set_cancel_requested(job_id, True)
        return updated, "cancellation_requested"


__all__ = [
    "OPENROUTER_BATCH_BASE", "OPENROUTER_PROVIDER",
    "BatchBudgetNotConfigured", "BatchCredentialUnavailable",
    "BatchHeadroomNotConfigured", "BatchNativeValidationError",
    "BatchPrivacyMismatch", "BatchProviderRetryableError",
    "BatchProviderTerminalError", "BatchResultArtifactError",
    "BatchUpstreamNotFound", "OpenRouterNativeBatchExecutor",
]
