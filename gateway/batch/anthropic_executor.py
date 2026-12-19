"""Anthropic native batch executor (default-off, synthetic-tested).

Delegates a whole ``NATIVE`` batch job to Anthropic Message Batches
(``POST /v1/messages/batches``, ``GET /v1/messages/batches/{id}``,
``POST /v1/messages/batches/{id}/cancel``, results at ``results_url``
as JSONL). NOT wired into HTTP dispatch by itself: activation needs
``FEATURE_NATIVE_BATCH`` (declared by the Anthropic adapter) AND the
operator allowlist AND an explicitly constructed executor with a
RuntimeGeneration-derived authority.

Contracts (same as the OpenRouter executor):
- Inline requests; mixed request types allowed (per-request params may
  differ in shape -- tools/system/messages -- but every request must
  carry ``max_tokens >= 1`` and a model; streaming rejected recursively).
- CAS claim before submit; upstream id persisted -> QUEUED.
- 429/5xx on submit is retryable within a retry budget (SUBMITTING
  stays claimable, never permanently UNCERTAIN on a retryable answer).
- Cancel endpoint IS wired: ``request_cancel`` POSTs the cancel
  endpoint for a QUEUED/RUNNING job; partial results that already
  succeeded are reconciled (recorded + budget spent portion booked),
  the remainder is recorded cancelled. The job is reported CANCELLED
  only once the provider is terminal.
- 24h expiry: provider ``expired`` status (or an ``expires_at`` in the
  past) -> FAILED, with any fetched partial results reconciled.
- Truncated/unmappable results -> UNCERTAIN, never partial-complete.
- Budget: atomic priced reserve via the existing BudgetGuard/ledger
  before submit; settle on KNOWN usage else retain liability.
- Auth reuses the existing Anthropic adapter headers (``x-api-key`` +
  ``anthropic-version``); no client headers are forwarded.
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
    BatchBudgetNotConfigured, BatchCredentialUnavailable,
    BatchHeadroomNotConfigured, BatchNativeValidationError,
    BatchPrivacyMismatch, BatchProviderRetryableError,
    BatchProviderTerminalError, BatchResultArtifactError,
    BatchUpstreamNotFound, authority_from_runtime as _authority_from_runtime,
    contains_zdr, find_rejected_key, read_json_body,
    resolve_managed_credential, usage_from_body, validate_enablement,
)
from gateway.batch.store import BatchExecutorAuthority, BatchJobStore
from gateway.batch.service import (
    BatchJobAlreadyClaimed, BatchJobNotFound, BatchSubmissionService,
)

ANTHROPIC_PROVIDER = "anthropic"
ANTHROPIC_BATCH_BASE = "https://api.anthropic.com"
ANTHROPIC_VERSION = "2023-06-01"
#: Message Batches expire after 24 hours.
BATCH_EXPIRY_SECONDS = 24 * 60 * 60

_NONTERMINAL = frozenset({"in_progress", "canceling", "cancelling"})
_TERMINAL = frozenset({"ended", "expired", "canceled", "cancelled", "failed"})

Transport = Callable[[str, str, Mapping[str, str], bytes], Tuple[int, Mapping[str, str], bytes]]


def _parse_jsonl(raw: bytes) -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    for line in raw.decode("utf-8", errors="strict").splitlines():
        line = line.strip()
        if not line:
            continue
        obj = json.loads(line)
        if not isinstance(obj, dict):
            raise ValueError("result line is not a JSON object")
        items.append(obj)
    return items


@dataclass
class AnthropicNativeBatchExecutor:
    """Native Anthropic Message Batches executor. Default-off."""

    store: BatchJobStore
    provider_caps: Any = None
    native_providers: Tuple[str, ...] = ()
    principal: Any = None
    base_url: str = ANTHROPIC_BATCH_BASE
    transport: Optional[Transport] = None
    credential_resolver: Optional[Callable[[str, str, str], Any]] = None
    credential_manager: Any = None
    budget_usd: float = 0.0
    budget_guard: Any = None
    accounting_service: Any = None
    estimate_micros: Optional[int] = None
    require_foreground_headroom: bool = False
    headroom_guard: Optional[Callable[..., Any]] = None
    max_polls: int = 100
    authority: Optional[BatchExecutorAuthority] = None
    max_submit_retries: int = 3
    anthropic_version: str = ANTHROPIC_VERSION
    _budgets: Dict[str, Any] = field(default_factory=dict)

    # -- authority / enablement / validation --------------------------------

    @classmethod
    def authority_from_runtime(cls, runtime_generation: Any, *,
                                 executor_id: str = "anthropic-native-batch") -> BatchExecutorAuthority:
        return _authority_from_runtime(runtime_generation, executor_id=executor_id)

    def _require_authority(self) -> BatchExecutorAuthority:
        if self.authority is None:
            raise BatchNativeValidationError(
                "native executor requires BatchExecutorAuthority derived from "
                "a pinned RuntimeGeneration (authority_from_runtime)")
        return self.authority

    def validate_enablement(self, record: BatchJobRecord) -> None:
        validate_enablement(
            record=record, provider_name=ANTHROPIC_PROVIDER,
            provider_caps=self.provider_caps,
            native_providers=self.native_providers, principal=self.principal)

    def validate_requests(self, requests: Sequence[Any]) -> List[Dict[str, Any]]:
        """Mixed request types; every request needs max_tokens>=1 + model."""
        if not requests or not list(requests):
            raise BatchNativeValidationError(
                "native batch requires at least one request")
        params_list: List[Dict[str, Any]] = []
        for index, item in enumerate(requests):
            if not isinstance(item, Mapping):
                raise BatchNativeValidationError(f"request {index} is not an object")
            body = dict(item)
            rejected = find_rejected_key(body)
            if rejected is not None:
                raise BatchNativeValidationError(
                    f"request {index}: field {rejected!r} is not supported by "
                    "Anthropic native batch and must not be silently dropped")
            if contains_zdr(body):
                raise BatchPrivacyMismatch(
                    f"request {index}: ZDR was requested, but this batch API "
                    "cannot honour ZDR")
            model = body.get("model")
            if not isinstance(model, str) or not model:
                raise BatchNativeValidationError(
                    f"request {index}: a model is required")
            max_tokens = body.get("max_tokens")
            if (isinstance(max_tokens, bool) or not isinstance(max_tokens, int)
                    or max_tokens < 1):
                raise BatchNativeValidationError(
                    f"request {index}: max_tokens must be an integer >= 1, "
                    f"got {max_tokens!r} (Anthropic Message Batches require it)")
            if not isinstance(body.get("messages"), list) or not body.get("messages"):
                raise BatchNativeValidationError(
                    f"request {index}: a non-empty 'messages' array is required")
            try:
                json.dumps(body)
            except (TypeError, ValueError) as exc:
                raise BatchNativeValidationError(
                    f"request {index}: body is not JSON-serializable") from exc
            params_list.append(body)
        return params_list

    def build_submit_payload(self, requests: Sequence[Any]) -> Dict[str, Any]:
        params_list = self.validate_requests(requests)
        return {"requests": [
            {"custom_id": f"req-{index}", "params": params}
            for index, params in enumerate(params_list)]}

    # -- credential / transport ----------------------------------------------

    def _resolve_credential(self, record: BatchJobRecord) -> Any:
        return resolve_managed_credential(
            record, credential_resolver=self.credential_resolver,
            credential_manager=self.credential_manager)

    def _headers(self, credential: Any) -> Dict[str, str]:
        # Reuse the EXISTING Anthropic adapter's header ownership
        # (x-api-key + required anthropic-version); no client headers.
        from gateway.providers.anthropic import AnthropicAdapter
        from gateway.providers.types import ProviderTarget
        adapter = AnthropicAdapter(anthropic_version=self.anthropic_version)
        target = ProviderTarget(base_url=self.base_url, provider=ANTHROPIC_PROVIDER)
        return adapter._headers(target, credential)

    def _send(self, method: str, path: str, credential: Any,
              body_obj: Optional[Dict[str, Any]] = None) -> Tuple[int, Any]:
        url = self.base_url.rstrip("/") + path
        headers = self._headers(credential)
        if self.transport is not None:
            raw = json.dumps(body_obj).encode("utf-8") if body_obj is not None else b""
            status, _h, resp_body = self.transport(method, url, headers, raw)
            return int(status), read_json_body(resp_body)
        from gateway.providers.anthropic import AnthropicAdapter
        from gateway.providers.types import ProviderRequest, ProviderTarget
        adapter = AnthropicAdapter(anthropic_version=self.anthropic_version)
        target = ProviderTarget(base_url=self.base_url, provider=ANTHROPIC_PROVIDER)
        raw = json.dumps(body_obj).encode("utf-8") if body_obj is not None else b""
        request = ProviderRequest(method, url, headers, raw)
        execution = adapter.send(request, timeout=60.0)
        response = execution.response
        if response is None:  # pragma: no cover - transport invariant
            raise BatchProviderRetryableError("empty provider response", status=0)
        return int(response.status), read_json_body(response.body or b"")

    def _fetch_results(self, credential: Any, parsed: Mapping[str, Any]) -> Any:
        """Results inline (parsed['results']) or JSONL at results_url."""
        if isinstance(parsed.get("results"), list):
            return parsed["results"]
        results_url = parsed.get("results_url")
        if not results_url:
            return None
        url = str(results_url)
        if url.startswith("http"):
            path = url[len(self.base_url.rstrip("/")):] if url.startswith(
                self.base_url.rstrip("/")) else url
        else:
            path = url
        if self.transport is not None:
            full = url if url.startswith("http") else self.base_url.rstrip("/") + path
            status, _h, body = self.transport("GET", full, self._headers(credential), b"")
            if status == 404:
                raise BatchUpstreamNotFound("results_url not found (ownership)")
            if status == 429 or 500 <= status < 600:
                raise BatchProviderRetryableError(
                    f"results fetch retryable status {status}", status=status)
            return _parse_jsonl(body)
        # Default transport: reuse _send only for JSON; results are JSONL,
        # so fetch raw via the adapter send boundary.
        from gateway.providers.anthropic import AnthropicAdapter
        from gateway.providers.types import ProviderRequest, ProviderTarget
        adapter = AnthropicAdapter(anthropic_version=self.anthropic_version)
        target = ProviderTarget(base_url=self.base_url, provider=ANTHROPIC_PROVIDER)
        full = url if url.startswith("http") else self.base_url.rstrip("/") + path
        request = ProviderRequest("GET", full, self._headers(credential), b"")
        execution = adapter.send(request, timeout=60.0)
        response = execution.response
        if response is None:  # pragma: no cover
            raise BatchProviderRetryableError("empty results response", status=0)
        if response.status == 404:
            raise BatchUpstreamNotFound("results_url not found (ownership)")
        if response.status == 429 or 500 <= response.status < 600:
            raise BatchProviderRetryableError(
                f"results fetch retryable status {response.status}",
                status=response.status)
        return _parse_jsonl(response.body or b"")

    # -- budget / headroom -----------------------------------------------------

    def _reserve_budget(self, record: BatchJobRecord) -> Any:
        if isinstance(self.budget_usd, bool) or not isinstance(self.budget_usd, (int, float)):
            raise BatchBudgetNotConfigured(
                f"batch budget must be numeric, got {self.budget_usd!r}")
        if not math.isfinite(float(self.budget_usd)) or float(self.budget_usd) < 0:
            raise BatchBudgetNotConfigured(
                f"batch budget must be finite and >= 0, got {self.budget_usd!r}")
        staged = None
        if self.store is not None and hasattr(self.store, "get_staged_payload_for_executor"):
            try:
                staged = self.store.get_staged_payload_for_executor(
                    record.job_id, authority=self.authority, executor=self)
            except Exception:
                staged = None
        from gateway.batch.budget import reserve_batch_budget
        model_to_reserve = ""
        if staged:
            models = {str(r.get("model") or "").strip() for r in staged if isinstance(r, dict)}
            models.discard("")
            if len(models) == 1:
                model_to_reserve = next(iter(models))
        budget = reserve_batch_budget(
            job_id=record.job_id, client=record.client, provider=record.provider,
            account=record.account, model=model_to_reserve,
            estimate_micros=self.estimate_micros, budget_usd=float(self.budget_usd),
            budget_guard=self.budget_guard, accounting_service=self.accounting_service,
            store=self.store, requests=staged)
        if budget is not None:
            self._budgets[record.job_id] = budget
        return budget

    def _settle_budget(self, job_id: str, *, usage: Any = None,
                       results: Any = None, terminal: str = "") -> None:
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
        in_tok = out_tok = None
        if results:
            ins, outs = [], []
            for r in results:
                u = getattr(r, "usage", None)
                if (u is not None
                        and u.input_tokens.provenance == UsageProvenance.KNOWN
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

    # -- submit ----------------------------------------------------------------

    def submit(self, job_id: str) -> BatchJobRecord:
        """CAS-claim, budget-reserve, submit, persist upstream id -> QUEUED."""
        authority = self._require_authority()
        record = self.store.get_job(job_id)
        if record is None:
            raise BatchJobNotFound(job_id)
        self.validate_enablement(record)
        if record.state == BatchJobState.QUEUED and record.upstream_batch_id:
            return record
        if record.state == BatchJobState.SUBMITTING and record.upstream_batch_id:
            self.store.update_state(job_id, BatchJobState.QUEUED)
            return self.store.get_job(job_id)  # type: ignore[return-value]
        retrying = False
        if record.state != BatchJobState.PENDING:
            if record.state == BatchJobState.SUBMITTING:
                attempts = int(record.submit_attempts or 0)
                if attempts >= max(1, self.max_submit_retries):
                    self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                    raise BatchJobNotFound(
                        f"job {job_id!r} exhausted its submit retry budget; "
                        "marked UNCERTAIN and never resubmitted")
                if attempts == 0:
                    self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                    raise BatchJobNotFound(
                        f"job {job_id!r} is SUBMITTING with no upstream id and "
                        "no recorded retryable answer (crash window); "
                        "marked UNCERTAIN and never resubmitted")
                retrying = True
            else:
                raise BatchJobAlreadyClaimed(job_id)
        claimed = record if retrying else self.store.claim_submission(job_id)
        if claimed is None:
            raise BatchJobAlreadyClaimed(job_id)
        budget = None
        permit = None
        try:
            try:
                if not retrying:
                    permit = self._acquire_headroom(claimed)
                    budget = self._reserve_budget(claimed)
                staged = self.store.get_staged_payload_for_executor(
                    job_id, authority=authority)
                if staged is None:
                    if budget is not None:
                        budget.release_unspent()
                    self.store.update_state(job_id, BatchJobState.FAILED)
                    raise BatchNativeValidationError(
                        "no staged payload available for the claimed job")
                payload = self.build_submit_payload(staged)
                credential = self._resolve_credential(claimed)
            except Exception:
                if not retrying:
                    if budget is not None:
                        budget.release_unspent()
                    self.store.update_state(job_id, BatchJobState.FAILED)
                raise
            try:
                status, parsed = self._send(
                    "POST", "/v1/messages/batches", credential, body_obj=payload)
            except BatchProviderRetryableError:
                raise
            except Exception as exc:
                if budget is not None:
                    budget.settle_partial(input_tokens=None, output_tokens=None,
                                          terminal="uncertain")
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                raise BatchProviderRetryableError(
                    f"batch submit transport failure: {exc}", status=0) from exc
            if status in (200, 202) and isinstance(parsed, Mapping) and parsed.get("id"):
                self.store.update_state(
                    job_id, BatchJobState.QUEUED, upstream_batch_id=str(parsed["id"]))
                return self.store.get_job(job_id)  # type: ignore[return-value]
            if status == 429:
                # Proven rejection before execution: no batch was created upstream.
                attempts = self.store.record_submit_retryable(job_id)
                if attempts >= max(1, self.max_submit_retries):
                    self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                    if budget is not None:
                        budget.settle_partial(input_tokens=None, output_tokens=None,
                                              terminal="submit_retry_exhausted")
                    raise BatchProviderRetryableError(
                        f"batch submit retry budget exhausted ({attempts}); "
                        "job marked UNCERTAIN", status=status)
                raise BatchProviderRetryableError(
                    f"batch submit rate-limited with status 429 "
                    f"(attempt {attempts}/{self.max_submit_retries}; job stays "
                    "SUBMITTING and claimable)", status=status)
            if 500 <= status < 600:
                # Ambiguous submit failure: upstream may have accepted the batch
                # before failing. Resubmitting risks duplicate execution.
                # Mark UNCERTAIN and retain conservative liability.
                if budget is not None:
                    budget.settle_partial(input_tokens=None, output_tokens=None,
                                          terminal="uncertain_submit_5xx")
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                raise BatchProviderRetryableError(
                    f"batch submit returned ambiguous 5xx status {status}; "
                    "marked UNCERTAIN to prevent duplicate submission",
                    status=status)
            if 400 <= status < 500:
                if budget is not None:
                    budget.release_unspent()
                self.store.update_state(job_id, BatchJobState.FAILED)
                raise BatchProviderTerminalError(
                    f"batch submit rejected with status {status}")
            if budget is not None:
                budget.settle_partial(input_tokens=None, output_tokens=None,
                                      terminal="uncertain")
            self.store.update_state(job_id, BatchJobState.UNCERTAIN)
            raise BatchProviderRetryableError(
                f"batch submit returned status {status} without a batch id",
                status=status)
        except BatchProviderRetryableError:
            raise
        except Exception:
            raise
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

    # -- poll ------------------------------------------------------------------

    @staticmethod
    def _map_results(raw_results: Any, record: BatchJobRecord,
                     *, partial_ok: bool) -> Optional[List[BatchRequestResult]]:
        """Map Anthropic JSONL results by custom_id, or None if unmappable.

        ``partial_ok`` (cancel/expire) allows a subset: unreported
        indices are recorded cancelled by the caller.
        """
        expected = record.request_count or len(record.requests)
        if not isinstance(raw_results, list):
            return None
        mapped: Dict[int, BatchRequestResult] = {}
        for item in raw_results:
            if not isinstance(item, Mapping):
                return None
            custom_id = str(item.get("custom_id") or "")
            if not custom_id.startswith("req-"):
                return None
            try:
                index = int(custom_id[len("req-"):])
            except ValueError:
                return None
            if index in mapped or not (0 <= index < expected):
                return None
            result = item.get("result")
            if not isinstance(result, Mapping):
                return None
            rtype = str(result.get("type") or "")
            if rtype == "succeeded":
                message = result.get("message")
                body = message if isinstance(message, Mapping) else {}
                mapped[index] = BatchRequestResult(
                    index=index, outcome=RequestOutcome.COMPLETED, status=200,
                    provider=record.provider, account=record.account,
                    model=str(body.get("model") or ""),
                    upstream_id=str(body.get("id") or ""),
                    evidence="native_batch_completed",
                    usage=usage_from_body(body))
            elif rtype in ("errored", "canceled", "cancelled"):
                mapped[index] = BatchRequestResult(
                    index=index,
                    outcome=(RequestOutcome.CANCELLED if rtype in ("canceled", "cancelled")
                             else RequestOutcome.FAILED),
                    status=0, provider=record.provider, account=record.account,
                    error_kind=("cancelled" if rtype in ("canceled", "cancelled")
                                else "provider_error"),
                    evidence="native_batch_request_failed")
            else:
                return None
        if not partial_ok and sorted(mapped) != list(range(expected)):
            return None
        return [mapped[i] for i in sorted(mapped)]

    def poll_once(self, job_id: str) -> BatchJobRecord:
        self._require_authority()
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
                "GET", f"/v1/messages/batches/{record.upstream_batch_id}", credential)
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
        provider_status = str(parsed.get("processing_status") or parsed.get("status") or "").lower()
        if provider_status in _NONTERMINAL:
            if provider_status == "in_progress" and record.state == BatchJobState.QUEUED:
                self.store.update_state(job_id, BatchJobState.RUNNING)
            return self.store.get_job(job_id)  # type: ignore[return-value]
        if provider_status not in _TERMINAL:
            raise BatchProviderRetryableError(
                f"batch poll returned unknown status {provider_status!r}", status=status)
        # Terminal: try to fetch results for reconciliation.
        raw_results: Any = None
        try:
            raw_results = self._fetch_results(credential, parsed)
        except (BatchUpstreamNotFound, BatchProviderRetryableError):
            raise
        except Exception as exc:
            raise BatchProviderRetryableError(
                f"batch results fetch failed: {exc}", status=0) from exc
        if provider_status == "ended":
            ordered = self._map_results(raw_results, record, partial_ok=False)
            if ordered is None:
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                return self.store.get_job(job_id)  # type: ignore[return-value]
            self.store.replace_results(job_id, ordered)
            usage = BatchSubmissionService._aggregate_usage(ordered)
            self.store.set_usage(job_id, usage)
            artifact = {
                "job_id": job_id, "upstream_batch_id": record.upstream_batch_id,
                "results": [
                    {"index": r.index, "outcome": r.outcome.value, "status": r.status,
                     "model": r.model, "upstream_id": r.upstream_id,
                     "error_kind": r.error_kind, "usage": r.usage.to_dict()}
                    for r in ordered],
                "usage": usage.to_dict(),
            }
            try:
                self.store.save_result_artifact(job_id, record.client, artifact)
            except Exception as exc:
                self._settle_budget(job_id, usage=usage, results=ordered, terminal="artifact_failed")
                self.store.update_state(job_id, BatchJobState.UNCERTAIN)
                raise BatchResultArtifactError(
                    f"failed to save result artifact for job {job_id!r}: {exc}") from exc
            self._settle_budget(job_id, usage=usage, results=ordered, terminal="completed")
            self.store.update_state(job_id, BatchJobState.COMPLETED)
            return self.store.get_job(job_id)  # type: ignore[return-value]
        if provider_status in ("canceled", "cancelled"):
            ordered = self._map_results(raw_results, record, partial_ok=True) or []
            self.store.replace_results(job_id, ordered)
            usage = BatchSubmissionService._aggregate_usage(ordered)
            self.store.set_usage(job_id, usage)
            self._settle_budget(job_id, results=ordered, terminal="cancelled")
            self.store.update_state(job_id, BatchJobState.CANCELLED)
            return self.store.get_job(job_id)  # type: ignore[return-value]
        # failed / expired (24h): reconcile any partial results, then FAILED.
        ordered = self._map_results(raw_results, record, partial_ok=True) or []
        if ordered:
            self.store.replace_results(job_id, ordered)
            usage = BatchSubmissionService._aggregate_usage(ordered)
            self.store.set_usage(job_id, usage)
        self._settle_budget(job_id, results=ordered, terminal=provider_status)
        self.store.update_state(job_id, BatchJobState.FAILED)
        return self.store.get_job(job_id)  # type: ignore[return-value]

    def poll_until_terminal(self, job_id: str, *,
                            max_polls: Optional[int] = None) -> BatchJobRecord:
        limit = self.max_polls if max_polls is None else max_polls
        record = self.poll_once(job_id)
        polls = 1
        while record.state in (BatchJobState.QUEUED, BatchJobState.RUNNING) and polls < limit:
            record = self.poll_once(job_id)
            polls += 1
        return record

    def request_cancel(self, job_id: str) -> Tuple[Optional[BatchJobRecord], str]:
        """Cancel via the provider cancel endpoint (wired, unlike OpenRouter).

        QUEUED/RUNNING with an upstream id: POST the cancel endpoint,
        flag ``cancellation_requested``, and stay QUEUED/RUNNING until
        the provider is terminal; partial results are then reconciled
        in ``poll_once``. PENDING: local cancel (no upstream work).
        """
        record = self.store.get_job(job_id)
        if record is None:
            return None, "not_found"
        if record.state in (BatchJobState.COMPLETED, BatchJobState.FAILED,
                            BatchJobState.CANCELLED):
            return record, "terminal"
        if record.state == BatchJobState.PENDING:
            updated = self.store.cancel_pending(job_id)
            if updated is not None and updated.state == BatchJobState.CANCELLED:
                return updated, "cancelled"
        if record.upstream_batch_id:
            credential = self._resolve_credential(record)
            try:
                status, parsed = self._send(
                    "POST",
                    f"/v1/messages/batches/{record.upstream_batch_id}/cancel",
                    credential, body_obj={})
            except Exception as exc:
                raise BatchProviderRetryableError(
                    f"batch cancel transport failure: {exc}", status=0) from exc
            if status == 404:
                self.store.transition_if(
                    job_id,
                    (BatchJobState.QUEUED, BatchJobState.RUNNING),
                    BatchJobState.UNCERTAIN)
                raise BatchUpstreamNotFound(
                    "cancel target not found (ownership): reconciliation required")
            if status == 429 or 500 <= status < 600:
                raise BatchProviderRetryableError(
                    f"batch cancel returned retryable status {status}", status=status)
            if not (200 <= status < 300):
                raise BatchProviderTerminalError(
                    f"batch cancel rejected with status {status}")
        updated = self.store.set_cancel_requested(job_id, True)
        return updated, "cancellation_requested"


__all__ = [
    "ANTHROPIC_BATCH_BASE", "ANTHROPIC_PROVIDER", "ANTHROPIC_VERSION",
    "BATCH_EXPIRY_SECONDS", "AnthropicNativeBatchExecutor",
]
