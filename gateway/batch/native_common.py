"""Shared helpers for native batch executors (OpenRouter/Anthropic/OpenAI).

Common fail-closed contracts every native executor reuses instead of
re-implementing: typed errors, recursive rejected-key / ZDR detection,
KNOWN-only usage extraction, managed-credential resolution, executor
authority derivation from a real ``RuntimeGeneration`` (``isinstance``
checked), and capability+allowlist enablement validation. Transport,
provider wire shapes, and poll mapping stay in each executor module.
"""
from __future__ import annotations

import json
from typing import Any, Mapping, Optional, Sequence

from gateway.batch.job import JobUsageSummary, UsageFigure, UsageProvenance

#: Request-body keys (at ANY nesting level) whose presence would require
#: a feature a native batch API cannot preserve, or a routing/privacy
#: override the executor must not silently drop.
REJECTED_KEYS = frozenset({
    "stream", "session_id", "session", "conversation", "conversation_id",
    "prompt_cache_key", "cache_affinity", "callback_url", "webhook_url",
    "callback", "webhook",
})


class BatchNativeValidationError(ValueError):
    """A native batch request violates a fail-closed shape/privacy rule."""


class BatchPrivacyMismatch(BatchNativeValidationError):
    """A privacy requirement (e.g. ZDR) cannot be honoured by this batch API."""


class BatchProviderRetryableError(RuntimeError):
    """Provider returned 429/5xx: typed retryable, job state unchanged."""

    def __init__(self, message: str, *, status: int = 0) -> None:
        super().__init__(message)
        self.status = status


class BatchProviderTerminalError(RuntimeError):
    """Provider returned a terminal/non-retryable error on submit."""


class BatchUpstreamNotFound(RuntimeError):
    """Provider 404 on poll (ownership/credential scope): reconcile, do not guess."""


class BatchBudgetNotConfigured(RuntimeError):
    """A priced budget is enforced but no reserver/estimate is available."""


class BatchCredentialUnavailable(RuntimeError):
    """No managed credential resolved for the exact provider/account."""


class BatchHeadroomNotConfigured(RuntimeError):
    """Foreground headroom was required but no headroom guard is configured."""


class BatchHeadroomUnavailable(RuntimeError):
    """Foreground headroom probe failed: no foreground slot is free."""


class BatchResultArtifactError(RuntimeError):
    """Saving the bounded result artifact failed after results settled.

    The job is reconciled to UNCERTAIN (never COMPLETED-without-results)
    and this typed error surfaces to the caller.
    """


def find_rejected_key(node: Any) -> Optional[str]:
    """Return the first rejected key found at any nesting level, else None.

    Walks mappings and lists/tuples recursively: a nested
    ``{"params": {"stream": true}}`` or ``{"options": {"callback_url":
    ...}}`` is rejected exactly like a top-level key, never silently
    dropped when the request is serialized for the provider.
    """
    if isinstance(node, Mapping):
        for key, value in node.items():
            if str(key) in REJECTED_KEYS:
                return str(key)
            found = find_rejected_key(value)
            if found is not None:
                return found
    elif isinstance(node, (list, tuple)):
        for item in node:
            found = find_rejected_key(item)
            if found is not None:
                return found
    return None


def contains_zdr(node: Any) -> bool:
    """True when any mapping at any depth sets ``zdr: true``."""
    if isinstance(node, Mapping):
        for key, value in node.items():
            if str(key).lower() == "zdr" and value is True:
                return True
            if contains_zdr(value):
                return True
    elif isinstance(node, (list, tuple)):
        return any(contains_zdr(item) for item in node)
    return False


def usage_from_body(body: Any) -> JobUsageSummary:
    """Extract KNOWN token usage from a provider result body, else UNKNOWN.

    Only provider-reported integer token counts become KNOWN; cost is
    never invented here (UNKNOWN unless the provider reported it).
    """
    unknown = JobUsageSummary(
        input_tokens=UsageFigure.unknown(),
        output_tokens=UsageFigure.unknown(),
        cost_usd=UsageFigure.unknown(),
        cost_micros=UsageFigure.unknown())
    if not isinstance(body, Mapping):
        return unknown
    usage = body.get("usage")
    if not isinstance(usage, Mapping):
        return unknown

    def figure(*names: str) -> UsageFigure:
        for name in names:
            value = usage.get(name)
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                return UsageFigure(int(value), UsageProvenance.KNOWN)
        return UsageFigure.unknown()

    return JobUsageSummary(
        input_tokens=figure("prompt_tokens", "input_tokens"),
        output_tokens=figure("completion_tokens", "output_tokens"),
        cost_usd=UsageFigure.unknown(),
        cost_micros=UsageFigure.unknown())


def authority_from_runtime(runtime_generation: Any, *,
                           executor_id: str = "native-batch-executor"):
    """Derive executor authority from a pinned RuntimeGeneration.

    Requires ``isinstance(runtime_generation, RuntimeGeneration)`` AND
    a ``BatchExecutorAuthority`` (``isinstance``-checked) carried
    either on its dedicated ``batch_executor_authority`` field or in
    its ``controllers["batch_executor"]`` slot. Duck-typed lookalikes,
    dicts, and strings fail closed: authority is never fabricated from
    caller-supplied shape.
    """
    from gateway.batch.store import BatchExecutorAuthority
    try:
        from gateway.runtime.context import RuntimeGeneration
    except Exception as exc:  # pragma: no cover - import invariant
        raise BatchNativeValidationError(
            "executor authority requires a RuntimeGeneration") from exc
    if not isinstance(runtime_generation, RuntimeGeneration):
        raise BatchNativeValidationError(
            "executor authority requires a pinned RuntimeGeneration "
            "(isinstance check failed)")
    nested = getattr(runtime_generation, "batch_executor_authority", None)
    if not isinstance(nested, BatchExecutorAuthority):
        nested = runtime_generation.controllers.get("batch_executor")
    if not isinstance(nested, BatchExecutorAuthority):
        raise BatchNativeValidationError(
            "RuntimeGeneration carries no BatchExecutorAuthority "
            "(batch_executor_authority / controllers['batch_executor'], "
            "isinstance check failed)")
    if executor_id and nested.executor_id != executor_id:
        raise BatchNativeValidationError(
            f"executor authority id {nested.executor_id!r} does not match "
            f"requested executor {executor_id!r}")
    return nested


def validate_enablement(*, record: Any, provider_name: str, provider_caps: Any,
                        native_providers: Sequence[str], principal: Any) -> None:
    """FEATURE_NATIVE_BATCH + operator allowlist + principal scope."""
    from gateway.batch.job import BatchExecutionMode
    from gateway.batch.service import BatchNotNativeCapable, BatchSubmissionService
    from gateway.providers.types import FEATURE_NATIVE_BATCH
    if record.provider != provider_name:
        raise BatchNotNativeCapable(
            f"native executor only serves provider {provider_name!r}, "
            f"got {record.provider!r}")
    if record.mode != BatchExecutionMode.NATIVE:
        raise BatchNotNativeCapable("job mode is not NATIVE")
    declared = bool(provider_caps is not None
                    and provider_caps.has_feature(FEATURE_NATIVE_BATCH))
    if not declared:
        raise BatchNotNativeCapable(
            "provider does not declare FEATURE_NATIVE_BATCH")
    allowlist = {str(p).strip().lower() for p in (native_providers or ())
                 if str(p).strip()}
    if record.provider.lower() not in allowlist:
        raise BatchNotNativeCapable(
            f"provider {record.provider!r} is not in the operator native "
            "allowlist")
    BatchSubmissionService.authorize_submission(
        principal, provider=record.provider, account=record.account)


def resolve_managed_credential(record: Any, *, credential_resolver=None,
                               credential_manager=None):
    """Resolve the managed credential for the exact provider/account."""
    from gateway.providers.types import ProviderCredential
    if credential_resolver is not None:
        resolved = credential_resolver(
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
    elif credential_manager is not None:
        from gateway.credentials.resolution import resolve_managed_credential
        _record, secret = resolve_managed_credential(
            credential_manager, record.provider, record.account,
            record.environment, record.provider)
        credential = ProviderCredential(
            secret=secret or "", provider=record.provider,
            account=record.account, managed_route=True)
    else:
        from gateway.credentials.credential_environment import (
            resolve_upstream_credential,
        )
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


def read_json_body(raw: bytes) -> Any:
    """Parse a JSON response body; None when empty/unparseable."""
    if not raw:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


__all__ = [
    "REJECTED_KEYS",
    "BatchBudgetNotConfigured", "BatchCredentialUnavailable",
    "BatchHeadroomNotConfigured", "BatchHeadroomUnavailable",
    "BatchNativeValidationError", "BatchPrivacyMismatch",
    "BatchProviderRetryableError", "BatchProviderTerminalError",
    "BatchResultArtifactError", "BatchUpstreamNotFound",
    "authority_from_runtime", "contains_zdr", "find_rejected_key",
    "read_json_body", "resolve_managed_credential", "usage_from_body",
    "validate_enablement",
]
