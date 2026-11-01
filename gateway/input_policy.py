"""Per-request input-token policy resolution and evaluation."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True)
class InputPolicyDecision:
    mode: str
    estimate_tokens: int
    estimate_basis: str
    warning_limit: int
    hard_limit: int
    limit_source: str

    @property
    def warning_exceeded(self) -> bool:
        return self.warning_limit > 0 and self.estimate_tokens > self.warning_limit

    @property
    def hard_limit_exceeded(self) -> bool:
        return self.hard_limit > 0 and self.estimate_tokens > self.hard_limit

    @property
    def reject(self) -> bool:
        return self.mode == "enforce" and self.hard_limit_exceeded


def evaluate_input_policy(
    *, config: Any, principal: Any, model_metadata: Mapping[str, Any] | None,
    estimated_tokens: int,
) -> InputPolicyDecision:
    """Resolve global, model, and authenticated-client limits for one request.

    A client grant is most specific, then the selected model's declared
    capability metadata, then the global default. Zero means unset at each
    level. This policy only evaluates; request parsing and delivery stay with
    their existing owners.
    """
    metadata = model_metadata if isinstance(model_metadata, Mapping) else {}
    quota = getattr(principal, "quotas", None)
    client_limit = (
        int(getattr(quota, "max_input_tokens_per_request", 0) or 0)
        if bool(getattr(principal, "authenticated", False)) else 0
    )
    model_limit = int(metadata.get("input_token_hard_limit", 0) or 0)
    global_limit = int(getattr(config, "input_hard_limit_tokens", 0) or 0)
    if client_limit:
        hard_limit, source = client_limit, "authenticated_client"
    elif model_limit:
        hard_limit, source = model_limit, "model_capability"
    else:
        hard_limit, source = global_limit, "global" if global_limit else "unset"

    warning_limit = int(metadata.get("input_token_warn_limit", 0) or 0)
    if not warning_limit:
        warning_limit = int(getattr(config, "input_warn_tokens", 0) or 0)
    return InputPolicyDecision(
        mode=str(getattr(config, "input_guard_mode", "observe") or "observe"),
        estimate_tokens=max(0, int(estimated_tokens)),
        estimate_basis="serialized_json_bytes_conservative_2x_estimate",
        warning_limit=warning_limit,
        hard_limit=hard_limit,
        limit_source=source,
    )
