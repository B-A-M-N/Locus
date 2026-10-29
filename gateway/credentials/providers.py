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
