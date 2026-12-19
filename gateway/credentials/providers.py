"""Provider-side credential capability interface and validation hooks.

THE HONEST-CAPABILITY CONSTRAINT
--------------------------------

The gateway can automate secret SELECTION, VERSIONING, ACTIVATION and
RETIREMENT itself. It CANNOT necessarily create or revoke keys at every
provider: provider-side rotation automation depends on whether the
provider exposes a supported credential-management API. This module
therefore defines a narrow capability interface with a DEFAULT
implementation that reports "unsupported" rather than pretending — and
the rotation transaction degrades honestly: when a provider cannot
revoke, the outcome and audit records say the revocation was NOT
performed and why.

THE NO-RATE-LIMIT-CYCLING CONSTRAINT
------------------------------------

Nothing in this module (or the package) cycles credentials to evade
provider rate limits. Multiple credentials represent genuinely separate,
permitted identities or redundancy — never a way to bypass a shared
account's limits. There is deliberately NO validation hook, adapter
method or manager path that consumes a rate-limit signal.

Provider isolation extends here too: `ProviderRegistry.adapter_for()`
matches provider ids EXACTLY and falls back to the unsupported default —
never to another provider's adapter.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict

from gateway.credentials.store import CredentialRecord, SecretValue


@dataclass(frozen=True)
class ValidationOutcome:
    """Result of a provider-side credential validation check.

    `performed` is False when the provider exposes no supported
    validation API — `ok` is then meaningless and callers must not
    pretend the credential was verified.
    """

    performed: bool
    ok: bool
    detail: str
    classification: str = "unknown"


@dataclass(frozen=True)
class ProviderOperationOutcome:
    """Result of a provider-side create/revoke operation.

    `performed` is False (with a `detail` reason) when the provider does
    not support the operation. Callers MUST record the reason instead of
    claiming success.
    """

    performed: bool
    detail: str


_VALIDATION_UNSUPPORTED = ValidationOutcome(
    performed=False,
    ok=False,
    detail=(
        "provider does not expose a supported credential-validation API; "
        "the credential was NOT verified against the provider"
    ),
)

_REVOKE_UNSUPPORTED = ProviderOperationOutcome(
    performed=False,
    detail=(
        "provider does not expose a supported credential-revocation API; "
        "the key was NOT revoked at the provider"
    ),
)

_CREATE_UNSUPPORTED = ProviderOperationOutcome(
    performed=False,
    detail=(
        "provider does not expose a supported credential-creation API; "
        "the key was NOT created at the provider"
    ),
)


class ProviderCredentialAdapter:
    """What the gateway may honestly do with one provider's credentials.

    The base implementation is the honest default: every provider-side
    operation reports "unsupported". Real adapters subclass this and
    override `supports_*` plus the corresponding operations. `validate`
    must be an AUTHORIZED, MINIMAL-COST check (for example a single
    lightweight authenticated request) — never a bulk data call.
    """

    provider_id: str = "unknown"

    def supports_create(self) -> bool:
        """Whether new keys can be created via the provider's API."""
        return False

    def supports_revoke(self) -> bool:
        """Whether keys can be revoked via the provider's API."""
        return False

    def supports_validate(self) -> bool:
        """Whether credentials can be validated via the provider's API."""
        return False

    # Stable capability vocabulary for status/control surfaces. The
    # supports_* methods remain for existing transaction callers.
    def can_create(self) -> bool:
        return self.supports_create()

    def can_revoke(self) -> bool:
        return self.supports_revoke()

    def can_validate(self) -> bool:
        return self.supports_validate()

    def validate(
        self, record: CredentialRecord, secret: SecretValue | None
    ) -> ValidationOutcome:
        """Minimal-cost authorized check that `secret` works for the
        provider/account. Default: unsupported, honestly reported."""
        return _VALIDATION_UNSUPPORTED

    def revoke(
        self, record: CredentialRecord, secret: SecretValue | None
    ) -> ProviderOperationOutcome:
        """Revoke the key at the provider. Default: unsupported, honestly
        reported — the caller records that revocation was NOT performed."""
        return _REVOKE_UNSUPPORTED

    def create(
        self, account: str, *, actor: str = ""
    ) -> ProviderOperationOutcome:
        """Create a new key at the provider (operator-initiated only).
        Default: unsupported, honestly reported."""
        return _CREATE_UNSUPPORTED


class UnsupportedProviderAdapter(ProviderCredentialAdapter):
    """The honest default adapter for providers without a registered
    integration: every provider-side operation reports unsupported."""

    def __init__(self, provider_id: str = "unknown") -> None:
        self.provider_id = provider_id


class OpenRouterCredentialAdapter(ProviderCredentialAdapter):
    """OpenRouter key validation through its authenticated metadata endpoint.

    This is credential management, not inference: it sends one bounded GET
    to OpenRouter's current-key endpoint and never invokes a model. OpenRouter
    exposes key administration endpoints, but those require a separate
    management key and this adapter holds only the candidate/serving key. It
    must not infer management authority from an ordinary key.
    """

    provider_id = "openrouter"
    VALIDATION_URL = "https://openrouter.ai/api/v1/key"

    def __init__(self, transport=None) -> None:
        if transport is None:
            from gateway.providers.openrouter import OpenRouterAdapter
            transport = OpenRouterAdapter()
        self._transport = transport

    def supports_validate(self) -> bool:
        return True

    def validate(self, record, secret) -> ValidationOutcome:
        if secret is None:
            return ValidationOutcome(
                True, False, "credential secret is unavailable",
                "invalid_credentials")
        from gateway.providers.types import ProviderRequest

        request = ProviderRequest(
            method="GET",
            url=self.VALIDATION_URL,
            headers={"Authorization": f"Bearer {secret.reveal()}",
                     "Accept": "application/json"},
            body=b"",
        )
        try:
            execution = self._transport.send(request, timeout=10.0)
            response = execution.response
            if response is None:
                return ValidationOutcome(
                    True, False, "provider returned no validation response",
                    "protocol_error")
            status = int(response.status)
            if response.stream is not None:
                try:
                    # The body is intentionally not parsed or retained. A
                    # bounded read also ensures the provider response is
                    # closed through the adapter's normal transport path.
                    response.stream.read(4096)
                finally:
                    close = getattr(response.stream, "close", None)
                    if callable(close):
                        close()
            if status == 200:
                return ValidationOutcome(
                    True, True, "provider confirmed credential validity",
                    "valid")
            if status in (401, 403):
                return ValidationOutcome(
                    True, False, "provider rejected the credential",
                    "invalid_credentials")
            if status == 429:
                return ValidationOutcome(
                    True, False, "provider validation was rate limited",
                    "rate_limited")
            if status >= 500:
                return ValidationOutcome(
                    True, False, "provider validation service is unavailable",
                    "provider_unavailable")
            return ValidationOutcome(
                True, False, "provider returned an unexpected validation status",
                "protocol_error")
        except Exception as exc:
            # Never propagate exception text: URL/header details can include
            # sensitive transport context. Classification remains typed.
            import urllib.error
            if isinstance(exc, (TimeoutError, urllib.error.URLError, OSError)):
                return ValidationOutcome(
                    True, False, "provider validation transport failed",
                    "provider_unavailable")
            return ValidationOutcome(
                True, False, "provider validation failed unexpectedly",
                "protocol_error")


class OpenCodeCredentialAdapter(ProviderCredentialAdapter):
    """Validate an OpenCode credential through its model catalog endpoint.

    This is a bounded metadata request, not inference. A successful catalog
    response confirms that the credential is accepted for catalog access; it
    does not prove that a particular model is entitled or executable.
    """

    _CATALOG_URLS = {
        "opencode_zen": "https://opencode.ai/inference/v1/models",
        "opencode_go": "https://opencode.ai/inference/go/v1/models",
    }

    def __init__(self, provider_id: str, transport=None) -> None:
        if provider_id not in self._CATALOG_URLS:
            raise ValueError("unsupported OpenCode provider identity")
        self.provider_id = provider_id
        if transport is None:
            from gateway.providers.registry import create
            transport = create(provider_id)
        self._transport = transport

    def supports_validate(self) -> bool:
        return True

    def validate(self, record, secret) -> ValidationOutcome:
        if secret is None:
            return ValidationOutcome(
                True, False, "credential secret is unavailable",
                "invalid_credentials")
        from gateway.providers.types import ProviderRequest

        request = ProviderRequest(
            method="GET",
            url=self._CATALOG_URLS[self.provider_id],
            headers={"Authorization": f"Bearer {secret.reveal()}",
                     "Accept": "application/json"},
            body=b"",
        )
        try:
            execution = self._transport.send(request, timeout=10.0)
            response = execution.response
            if response is None:
                return ValidationOutcome(
                    True, False, "provider returned no validation response",
                    "protocol_error")
            status = int(response.status)
            if response.stream is not None:
                try:
                    response.stream.read(4096)
                finally:
                    close = getattr(response.stream, "close", None)
                    if callable(close):
                        close()
            if status == 200:
                return ValidationOutcome(
                    True, True,
                    "OpenCode accepted the credential for model catalog access",
                    "valid")
            if status == 401:
                return ValidationOutcome(
                    True, False, "OpenCode rejected the credential",
                    "invalid_credentials")
            if status == 403:
                return ValidationOutcome(
                    True, False,
                    "OpenCode denied model catalog access; model entitlement remains unverified",
                    "forbidden_or_unentitled")
            if status == 429:
                return ValidationOutcome(
                    True, False, "OpenCode credential validation was rate limited",
                    "rate_limited")
            if status >= 500:
                return ValidationOutcome(
                    True, False, "OpenCode validation service is unavailable",
                    "provider_unavailable")
            return ValidationOutcome(
                True, False, "OpenCode returned an unexpected validation status",
                "protocol_error")
        except Exception as exc:
            import urllib.error
            if isinstance(exc, (TimeoutError, urllib.error.URLError, OSError)):
                return ValidationOutcome(
                    True, False, "OpenCode validation transport failed",
                    "provider_unavailable")
            return ValidationOutcome(
                True, False, "OpenCode validation failed unexpectedly",
                "protocol_error")


def build_provider_credential_registry() -> ProviderRegistry:
    """Compose the credential-management adapters registered at runtime."""
    registry = ProviderRegistry()
    registry.register_adapter(OpenRouterCredentialAdapter())
    registry.register_adapter(OpenCodeCredentialAdapter("opencode_go"))
    registry.register_adapter(OpenCodeCredentialAdapter("opencode_zen"))
    return registry


class ProviderRegistry:
    """Maps provider ids to their credential adapters.

    Lookups are EXACT id matches. A provider without a registered adapter
    gets `UnsupportedProviderAdapter` — never another provider's adapter
    (no cross-provider fallback, mirroring the credential-selection
    isolation invariant).
    """

    def __init__(self) -> None:
        self._adapters: Dict[str, ProviderCredentialAdapter] = {}

    def register_adapter(self, adapter: ProviderCredentialAdapter) -> None:
        if not adapter.provider_id or not adapter.provider_id.strip():
            raise ValueError("adapter provider_id must be a non-empty string")
        self._adapters[adapter.provider_id] = adapter

    def adapter_for(self, provider_id: str) -> ProviderCredentialAdapter:
        """Return the exact-match adapter, or the unsupported default.

        Never raises: the default adapter honestly reports unsupported
        capabilities, which is the correct behaviour for an unregistered
        provider.
        """
        adapter = self._adapters.get(provider_id)
        if adapter is not None:
            return adapter
        return UnsupportedProviderAdapter(provider_id)

    def registered_providers(self) -> tuple[str, ...]:
        return tuple(sorted(self._adapters))
