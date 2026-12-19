"""Capability-gated microbatch policy and compatibility key (LOC-R28-02, R28-03)."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from typing import Any, Mapping


@dataclass(frozen=True)
class MicrobatchPolicy:
    """Conservative, opt-in bounds for capability-gated microbatching."""

    enabled: bool = False
    max_items: int = 8
    max_wait_ms: int = 25
    max_total_input_tokens: int = 16_384
    max_total_payload_bytes: int = 512 * 1024

    def __post_init__(self) -> None:
        if self.max_items < 1 or self.max_items > 128:
            raise ValueError("max_items must be between 1 and 128")
        if self.max_wait_ms < 0 or self.max_wait_ms > 5_000:
            raise ValueError("max_wait_ms must be between 0 and 5000")
        if self.max_total_input_tokens < 1:
            raise ValueError("max_total_input_tokens must be >= 1")
        if self.max_total_payload_bytes < 1:
            raise ValueError("max_total_payload_bytes must be >= 1")


@dataclass(frozen=True)
class MicrobatchCompatibilityKey:
    """Strict isolation key; only identical keys may share an aggregate dispatch."""

    provider: str
    account: str
    model: str
    credential_lineage: str
    principal_isolation_group: str
    protocol_and_capabilities: str
    execution_params_digest: str
    transport_policy_digest: str
    deadline_class: str

    @classmethod
    def build(
        cls,
        *,
        provider: str,
        account: str,
        model: str,
        credential_lineage: str,
        principal_isolation_group: str,
        protocol: str,
        requested_capabilities: tuple[str, ...] = (),
        execution_params: Mapping[str, Any] | None = None,
        transport_policy_digest: str = "",
        deadline_class: str = "standard",
    ) -> "MicrobatchCompatibilityKey":
        caps_str = f"{protocol}:" + ",".join(sorted(set(requested_capabilities)))
        params_raw = json.dumps(
            dict(execution_params or {}), sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode("utf-8")
        params_digest = hashlib.sha256(params_raw).hexdigest()[:16]
        return cls(
            provider=str(provider),
            account=str(account),
            model=str(model),
            credential_lineage=str(credential_lineage),
            principal_isolation_group=str(principal_isolation_group),
            protocol_and_capabilities=caps_str,
            execution_params_digest=params_digest,
            transport_policy_digest=str(transport_policy_digest),
            deadline_class=str(deadline_class),
        )


def backend_supports_verified_microbatch(backend: Any) -> bool:
    """Return True ONLY when the backend explicitly exposes a verified multi-request contract.

    Never infers microbatch support from ordinary chat-completion compatibility.
    Also refuses aggregation if the backend cannot safely distinguish individual
    requests (R28-03).
    """
    return bool(
        getattr(backend, "supports_microbatch_aggregation", False) is True
        and getattr(backend, "distinguishes_individual_requests", False) is True
        and callable(getattr(backend, "execute_aggregate", None))
    )


__all__ = [
    "MicrobatchCompatibilityKey",
    "MicrobatchPolicy",
    "backend_supports_verified_microbatch",
]
